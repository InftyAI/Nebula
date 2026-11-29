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

// Package server is the dashboard's HTTP surface: a JSON API over the cluster's Nebula objects and
// the manager's metrics, plus the embedded frontend. It is read-only and unauthenticated by design;
// reach it with kubectl port-forward (see the component README).
package server

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
	"github.com/InftyAI/Nebula/components/dashboard/internal/opencost"
	"github.com/InftyAI/Nebula/components/dashboard/internal/prom"
	"github.com/InftyAI/Nebula/components/dashboard/internal/view"
	"github.com/InftyAI/Nebula/pkg/provider"
)

// Ranges are the time windows a chart may be asked for. A closed set keeps a stray request from
// asking Prometheus for a year at 15s resolution.
var Ranges = map[string]time.Duration{
	"30m": 30 * time.Minute,
	"1h":  time.Hour,
	"6h":  6 * time.Hour,
	"24h": 24 * time.Hour,
	"7d":  7 * 24 * time.Hour,
}

// points is how many samples a chart is drawn from, whatever its range.
const points = 180

type Server struct {
	Reader client.Reader
	// Prom is nil when no Prometheus is configured: the live state still works, charts do not.
	Prom      *prom.Client
	Clusters  []view.Cluster
	Offerings map[string][]provider.Offering
	// OpenCost prices kubernetes-provider claims; nil leaves them untracked.
	OpenCost *opencost.Store
	Frontend http.Handler
	Log      *slog.Logger
	Now      func() time.Time

	charts chartCache
}

// HealthHandler serves GET /healthz and nothing else, for a listener on the Pod IP: the probes
// reach it there, and it must not hand the data the loopback-only Handler serves to other Pods.
func HealthHandler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	return mux
}

func (s *Server) Handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/config", gzipped(s.config))
	mux.HandleFunc("GET /api/state", gzipped(s.state))
	mux.HandleFunc("GET /api/charts/{id}", gzipped(s.chart))
	mux.HandleFunc("GET /api/yaml/{kind}/{name}", gzipped(s.yaml))
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte("ok")) })
	mux.Handle("/", s.Frontend)
	return mux
}

type configResponse struct {
	Prometheus bool `json:"prometheus"`
	// SelectionGate is sent rather than spelled in the frontend, so the domain lives only in names.
	SelectionGate string       `json:"selectionGate"`
	Charts        []prom.Chart `json:"charts"`
	Ranges        []string     `json:"ranges"`
}

func (s *Server) config(w http.ResponseWriter, _ *http.Request) {
	resp := configResponse{Prometheus: s.Prom != nil, SelectionGate: names.ProviderSelectionGate, Charts: []prom.Chart{}, Ranges: []string{"30m", "1h", "6h", "24h", "7d"}}
	if s.Prom != nil {
		resp.Charts = prom.Charts
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) state(w http.ResponseWriter, r *http.Request) {
	in, err := s.inputs(r.Context())
	if err != nil {
		s.Log.Error("listing cluster state", "err", err)
		writeError(w, http.StatusBadGateway, "listing cluster state: "+err.Error())
		return
	}
	in.Auth = s.auth(r.Context())
	writeJSON(w, http.StatusOK, view.Build(s.Now(), in))
}

func (s *Server) inputs(ctx context.Context) (view.Inputs, error) {
	var (
		claims nebulav1alpha1.NodeClaimList
		pools  nebulav1alpha1.NodePoolList
		pods   corev1.PodList
		nodes  corev1.NodeList
	)
	// The Pod and Node lists are narrowed by the cache's own selectors (see cmd/main.go); the
	// selectors here repeat them so a Reader without that cache, as in tests, returns the same set.
	err := errors.Join(
		s.Reader.List(ctx, &claims),
		s.Reader.List(ctx, &pools),
		s.Reader.List(ctx, &pods, client.MatchingLabels{names.EnabledLabel: "true"}),
		s.Reader.List(ctx, &nodes, client.HasLabels{names.ProviderLabel}),
	)
	s.remember(claims.Items)
	return view.Inputs{
		Claims:    claims.Items,
		Pools:     pools.Items,
		Pods:      pods.Items,
		Nodes:     nodes.Items,
		Clusters:  s.Clusters,
		Offerings: s.Offerings,
		ExternalCost: func(cluster, namespace, pod string) (float64, bool) {
			c, ok := s.OpenCost.Lookup(cluster, namespace, pod)
			return c.USDPerHour, ok
		},
	}, err
}

// auth reads each provider's credential state from the manager's gauge. Best effort: a slow or
// failing Prometheus leaves every provider AuthUnknown rather than failing the page.
func (s *Server) auth(ctx context.Context) map[string]string {
	if s.Prom == nil {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, 3*time.Second)
	defer cancel()
	series, err := s.Prom.Query(ctx, `max by (provider) (nebula_provider_auth_failing)`)
	if err != nil {
		s.Log.Warn("reading provider auth from Prometheus", "err", err)
		return nil
	}
	out := map[string]string{}
	for _, se := range series {
		if len(se.Points) == 0 {
			continue
		}
		state := view.AuthOK
		if se.Points[0][1] >= 1 {
			state = view.AuthFailing
		}
		out[se.Labels["provider"]] = state
	}
	return out
}

// yamlKinds is what /api/yaml serves: Nebula's own objects only. Pods are left out on purpose: a
// Pod's env is plain text and often holds a tenant's tokens, and this endpoint has no auth.
var yamlKinds = map[string]func() client.Object{
	"nodeclaims": func() client.Object { return &nebulav1alpha1.NodeClaim{} },
	"nodepools":  func() client.Object { return &nebulav1alpha1.NodePool{} },
}

// yaml renders one object as `kubectl get -o yaml` would, minus managedFields (kubectl hides them
// too). Objects come from the cache, which drops TypeMeta, so apiVersion and kind are restored.
func (s *Server) yaml(w http.ResponseWriter, r *http.Request) {
	newObj, ok := yamlKinds[r.PathValue("kind")]
	if !ok {
		writeError(w, http.StatusNotFound, "no YAML for kind "+r.PathValue("kind"))
		return
	}
	obj := newObj()
	if err := s.Reader.Get(r.Context(), client.ObjectKey{Name: r.PathValue("name")}, obj); err != nil {
		code := http.StatusBadGateway
		if apierrors.IsNotFound(err) {
			code = http.StatusNotFound
		}
		writeError(w, code, err.Error())
		return
	}
	obj.SetManagedFields(nil)
	gvk := names.GroupVersion.WithKind(map[string]string{"nodeclaims": "NodeClaim", "nodepools": "NodePool"}[r.PathValue("kind")])
	obj.GetObjectKind().SetGroupVersionKind(gvk)
	out, err := yaml.Marshal(obj)
	if err != nil {
		writeError(w, http.StatusInternalServerError, err.Error())
		return
	}
	w.Header().Set("Content-Type", "application/yaml; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	_, _ = w.Write(out)
}

// zeroFill puts every series on the full grid of the window, 0 where Prometheus had no point.
func zeroFill(series []prom.Series, start, end time.Time, step time.Duration) {
	for i := range series {
		have := make(map[int64]float64, len(series[i].Points))
		for _, p := range series[i].Points {
			have[int64(p[0])] = p[1]
		}
		// The grid Prometheus evaluates on: start, then every step, up to end.
		pts := make([][2]float64, 0, int(end.Sub(start)/step)+1)
		for t := start; !t.After(end); t = t.Add(step) {
			pts = append(pts, [2]float64{float64(t.Unix()), have[t.Unix()]})
		}
		series[i].Points = pts
	}
}

// bucketFor is a Buckets chart's interval for a range: a readable unit ("per hour") a few dozen
// times across the window, never shorter than a minute so each holds two scrapes.
func bucketFor(rng time.Duration) time.Duration {
	switch {
	case rng <= 30*time.Minute:
		return time.Minute
	case rng <= time.Hour:
		return 5 * time.Minute
	case rng <= 6*time.Hour:
		return 15 * time.Minute
	case rng <= 24*time.Hour:
		return time.Hour
	default:
		return 6 * time.Hour
	}
}

// kubernetesCost is the kubernetes part of an OpenCost-merged chart (see openCostSplit): the
// manager's cost counter never has it. One series per value of label, each bar the dollars in its
// own interval (t-step, t], as the counter's increase is, read from OpenCost's history in memory.
func (s *Server) kubernetesCost(start, end time.Time, step time.Duration, label string, key func(opencost.Dims) string) []prom.Series {
	byKey := map[string]*prom.Series{}
	for t := start; !t.After(end); t = t.Add(step) {
		usd, ok := s.OpenCost.Cost(t.Add(-step), t)
		if !ok {
			continue
		}
		sums := map[string]float64{}
		for d, v := range usd {
			sums[key(d)] += v
		}
		for k, v := range sums {
			if byKey[k] == nil {
				byKey[k] = &prom.Series{Labels: map[string]string{label: k}, Points: [][2]float64{}}
			}
			byKey[k].Points = append(byKey[k].Points, [2]float64{float64(t.Unix()), v})
		}
	}
	out := []prom.Series{}
	for _, k := range slices.Sorted(maps.Keys(byKey)) {
		out = append(out, *byKey[k])
	}
	return out
}

// openCostSplit names, for each chart OpenCost adds kubernetes to, the label it splits by.
var openCostSplit = map[string]struct {
	label string
	key   func(opencost.Dims) string
}{
	"cost_by_provider":      {"provider", func(opencost.Dims) string { return provider.ProviderKubernetes }},
	"cost_by_accelerator":   {"accelerator", func(d opencost.Dims) string { return d.Accelerator }},
	"cost_by_capacity_type": {"capacity_type", func(d opencost.Dims) string { return d.CapacityType }},
}

// mergeSeries adds k into the series with the same labels (aws and kubernetes can both run
// "l4"), or appends it. Both sit on the chart's grid, so timestamps match exactly.
func mergeSeries(series []prom.Series, k prom.Series) []prom.Series {
	for i := range series {
		if !maps.Equal(series[i].Labels, k.Labels) {
			continue
		}
		at := map[float64]int{}
		for j, p := range series[i].Points {
			at[p[0]] = j
		}
		for _, p := range k.Points {
			if j, ok := at[p[0]]; ok {
				series[i].Points[j][1] += p[1]
			} else {
				series[i].Points = append(series[i].Points, p)
			}
		}
		slices.SortFunc(series[i].Points, func(a, b [2]float64) int { return cmp.Compare(a[0], b[0]) })
		return series
	}
	return append(series, k)
}

// remember hands OpenCost what each kubernetes claim's Pod runs on, so its cost splits by
// accelerator and capacity after the claim is gone. The claim name is the real Pod's name.
func (s *Server) remember(claims []nebulav1alpha1.NodeClaim) {
	if s.OpenCost == nil {
		return
	}
	clusterIn := map[string]string{}
	for _, cl := range s.Clusters {
		clusterIn[cl.Region] = cl.Name
	}
	for _, c := range claims {
		if c.Spec.Provider != provider.ProviderKubernetes {
			continue
		}
		accel, _, _ := strings.Cut(c.Spec.Accelerator, ":")
		d := opencost.Dims{Accelerator: cmp.Or(accel, "none"), CapacityType: cmp.Or(string(c.Spec.CapacityType), "none")}
		s.OpenCost.Remember(clusterIn[c.Spec.Region], c.Spec.PodRef.Namespace, c.Name, d)
	}
}

type chartResponse struct {
	Chart prom.Chart `json:"chart"`
	Step  int        `json:"step"`
	// Start and End are the window asked for, in unix seconds. The axis spans them, not just the
	// data: a series that stopped (a latency with nothing to measure) must not end the chart early.
	Start  int64         `json:"start"`
	End    int64         `json:"end"`
	Series []prom.Series `json:"series"`
	// Partial is set while OpenCost history is still loading after a start: the kubernetes part
	// is short, so the response is not cached and the page asks again soon.
	Partial bool `json:"partial,omitempty"`
}

func (s *Server) chart(w http.ResponseWriter, r *http.Request) {
	if s.Prom == nil {
		writeError(w, http.StatusNotFound, "no Prometheus configured: start the dashboard with --prometheus-url")
		return
	}
	c, ok := prom.ChartByID(r.PathValue("id"))
	if !ok {
		writeError(w, http.StatusNotFound, "unknown chart "+r.PathValue("id"))
		return
	}
	rng, ok := Ranges[r.URL.Query().Get("range")]
	if !ok {
		rng = time.Hour
	}
	p := r.URL.Query().Get("provider")
	if p != "" && !prom.ValidProvider(p) {
		writeError(w, http.StatusBadRequest, "invalid provider "+p)
		return
	}
	by := r.URL.Query().Get("by")
	if c, ok = c.GroupedBy(by); !ok {
		writeError(w, http.StatusBadRequest, "chart "+c.ID+" cannot be broken down by "+by)
		return
	}
	rangeName := r.URL.Query().Get("range")
	// Every viewer shares one query per chart, range and provider: a Prometheus range query costs
	// the same for each tab that asks, and moves only as fast as the scrape.
	resp, err := s.charts.get(c.ID+"|"+rangeName+"|"+p+"|"+by, func() (chartResponse, error) {
		// Not the request's context: a viewer that leaves must not fail the others waiting on it.
		ctx, cancel := context.WithTimeout(context.WithoutCancel(r.Context()), time.Minute)
		defer cancel()
		return s.computeChart(ctx, c, rng, p)
	})
	if err != nil {
		s.Log.Warn("querying chart", "chart", c.ID, "err", err)
		writeError(w, http.StatusBadGateway, err.Error())
		return
	}
	writeJSON(w, http.StatusOK, resp)
}

func (s *Server) computeChart(ctx context.Context, c prom.Chart, rng time.Duration, p string) (chartResponse, error) {
	step := (rng / points).Truncate(time.Second)
	if step < 15*time.Second {
		step = 15 * time.Second
	}
	if c.Buckets {
		step = bucketFor(rng)
	}
	end := s.Now()
	series, err := s.Prom.QueryRange(ctx, c.Expr(p, step), end.Add(-rng), end, step)
	if err != nil {
		return chartResponse{}, err
	}
	partial := false
	if split, ok := openCostSplit[c.ID]; ok && s.OpenCost != nil && (p == "" || p == provider.ProviderKubernetes) {
		var claims nebulav1alpha1.NodeClaimList
		if err := s.Reader.List(ctx, &claims); err == nil {
			s.remember(claims.Items)
		}
		for _, k := range s.kubernetesCost(end.Add(-rng), end, step, split.label, split.key) {
			series = mergeSeries(series, k)
		}
		partial = !s.OpenCost.Backfilled()
	}

	// A per-interval series that stayed 0 all window (a counter that stopped just before it) is a
	// zero legend entry and nothing else. A latency chart keeps its: a flat zero there is a reading.
	if c.Buckets {
		series = slices.DeleteFunc(series, func(se prom.Series) bool {
			return !slices.ContainsFunc(se.Points, func(p [2]float64) bool { return p[1] > 0 })
		})
	}
	if c.ZeroFill {
		zeroFill(series, end.Add(-rng), end, step)
	}
	return chartResponse{Chart: c, Step: int(step.Seconds()), Start: end.Add(-rng).Unix(), End: end.Unix(), Series: series, Partial: partial}, nil
}

// chartTTL is how long a computed chart is served to every viewer: the frontend's fastest refresh.
const chartTTL = 30 * time.Second

// chartCache holds the latest response per chart, range and provider, and makes requests that
// arrive while one is being computed wait for it rather than query again. Errors and partial responses
// are not kept.
type chartCache struct {
	mu      sync.Mutex
	entries map[string]*chartEntry
}

type chartEntry struct {
	done chan struct{} // closed once resp and err are set
	at   time.Time
	resp chartResponse
	err  error
}

func (cc *chartCache) get(key string, fill func() (chartResponse, error)) (chartResponse, error) {
	cc.mu.Lock()
	if cc.entries == nil {
		cc.entries = map[string]*chartEntry{}
	}
	if e, ok := cc.entries[key]; ok {
		select {
		case <-e.done:
			if time.Since(e.at) < chartTTL {
				cc.mu.Unlock()
				return e.resp, e.err
			}
		default: // in flight: wait for it
			cc.mu.Unlock()
			<-e.done
			return e.resp, e.err
		}
	}
	e := &chartEntry{done: make(chan struct{})}
	cc.entries[key] = e
	cc.mu.Unlock()

	e.resp, e.err = fill()
	e.at = time.Now()
	close(e.done)
	if e.err != nil || e.resp.Partial {
		cc.mu.Lock()
		if cc.entries[key] == e {
			delete(cc.entries, key)
		}
		cc.mu.Unlock()
	}
	return e.resp, e.err
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, code int, msg string) {
	writeJSON(w, code, map[string]string{"error": msg})
}
