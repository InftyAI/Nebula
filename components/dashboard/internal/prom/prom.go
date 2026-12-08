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

// Package prom reads the manager's nebula_* series back out of Prometheus. The browser names a
// chart, never PromQL: the queries live here so their windows encode what docs/metrics.md says
// about each series, and the dashboard is not an open query proxy.
package prom

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// Units the frontend formats by.
const (
	UnitSeconds = "seconds"
	UnitUSD     = "usd"
	UnitCount   = "count"
)

// Chart is one named query. Its expr holds placeholders Expr fills: {F} the provider matcher, [W]
// the rate window, STEP the interval in seconds, RES a subquery's resolution, and {BY} the
// breakdown GroupedBy picks.
type Chart struct {
	ID      string `json:"id"`
	Group   string `json:"group"`
	Title   string `json:"title"`
	Unit    string `json:"unit"`
	Stacked bool   `json:"stacked"`
	// Buckets charts plot an amount per interval (a rate times STEP, the interval in seconds), at
	// fixed, readable intervals per range (see server.bucketFor) rather than the usual 1/180th.
	Buckets bool `json:"buckets"`
	// ZeroFill draws a missing point as 0: for a count or an amount, no series at a moment means
	// none, where for a latency it means nothing was measured.
	ZeroFill    bool   `json:"-"`
	Description string `json:"description"`
	// Legend names the labels a series is identified by, in display order.
	Legend []string `json:"legend"`
	// Level marks a per-interval chart whose bars are peaks of a level (Instances), not amounts:
	// they do not add up, so its legend shows the highest and its tooltip no total.
	Level bool `json:"level,omitempty"`
	// Source names the metric the chart reads, shown under its title so a reader can go from the
	// chart to the metric in Prometheus, docs/metrics.md or the code.
	Source string `json:"source"`
	// Dims are the labels a reader may break the chart down by, the first the default. The expr
	// holds {BY} for the one chosen (see GroupedBy), which then is the whole Legend.
	Dims []string `json:"dims,omitempty"`
	expr string
}

// GroupedBy is c broken down by the label by, or by its first Dim when by is empty. False when c
// has no Dims and by is set, or by is not one of them: by is spliced into PromQL.
func (c Chart) GroupedBy(by string) (Chart, bool) {
	if len(c.Dims) == 0 {
		return c, by == ""
	}
	if by == "" {
		by = c.Dims[0]
	}
	if !slices.Contains(c.Dims, by) {
		return c, false
	}
	c.expr = strings.ReplaceAll(c.expr, "{BY}", by)
	c.Legend = []string{by}
	return c, true
}

// p95 renders a histogram's p95 per value of the chart's chosen dimension (see GroupedBy).
func p95(metric string) string {
	return `histogram_quantile(0.95, sum by (le, {BY}) (rate(` + metric + `_bucket{F}[W])))`
}

// candidateDims are the candidate labels a duration chart may be broken down by.
var candidateDims = []string{"provider", "accelerator", "region", "capacity_type"}

// Charts in page order: what it costs, how big the fleet is, then placement and provisioning, each
// with its durations and why it failed. Group is the section heading. Group is the section heading.
var Charts = []Chart{
	// From the manager's NodeClaims: the claims are the instances, so this reads Nebula's own few
	// series instead of every Pod's phase in the cluster.
	{ID: "instances_live", Group: "Fleet", Title: "Instances", Source: "nebula_nodeclaims", Unit: UnitCount, Stacked: true, Buckets: true, Level: true, ZeroFill: true, Legend: []string{"provider"},
		Description: "Most instances running at once in each interval: Allocated NodeClaims, whose instance exists and bills. Allocated includes an instance still booting.",
		// The peak, so a burst shorter than the interval still shows. Summed per scrape target, then
		// the largest: every manager replica exports the same counts. Bound is Allocated's name in
		// series recorded before the rename; dropping it would blank the chart's history.
		expr: `max_over_time((max by (provider) (sum by (provider, instance) (nebula_nodeclaims{F,phase=~"Allocated|Bound"})))[STEPs:RESs])`},
	// From the manager, not kube-state-metrics: only the NodeClaim knows each instance's GPU type, and
	// the count is a value here because PromQL cannot sum nebula_nodeclaims' accelerator_count label.
	{ID: "gpus", Group: "Fleet", Title: "GPUs", Source: "nebula_nodeclaim_accelerators", Unit: UnitCount, Stacked: true, Buckets: true, Level: true, ZeroFill: true, Legend: []string{"accelerator"},
		Description: "Most requested GPU units on Allocated NodeClaims at once in each interval, by accelerator pool type: a claim requesting 8 GPUs counts 8.",
		expr:        `max_over_time((max by (accelerator) (sum by (accelerator, instance) (nebula_nodeclaim_accelerators{F,phase=~"Allocated|Bound"})))[STEPs:RESs])`},

	{ID: "cost_by_provider", Group: "Cost", Title: "Cost by provider", Source: "nebula_cost_usd_total + OpenCost", Unit: UnitUSD, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"provider"},
		Description: "Dollars spent in each interval. kubernetes is from OpenCost.",
		expr:        `sum by (provider) (increase(nebula_cost_usd_total{F}[STEPs]))`},
	{ID: "cost_by_accelerator", Group: "Cost", Title: "Cost by accelerator", Source: "nebula_cost_usd_total + OpenCost", Unit: UnitUSD, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"accelerator"},
		Description: "Dollars spent in each interval; kubernetes from OpenCost. none is CPU-only; unknown is a kubernetes instance whose accelerator OpenCost does not record.",
		expr:        `sum by (accelerator) (increase(nebula_cost_usd_total{F}[STEPs]))`},
	{ID: "cost_by_capacity_type", Group: "Cost", Title: "Cost by capacity type", Source: "nebula_cost_usd_total + OpenCost", Unit: UnitUSD, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"capacity_type"},
		Description: "Dollars spent in each interval. A slide from Spot to OnDemand is a cost regression with no error anywhere.",
		expr:        `sum by (capacity_type) (increase(nebula_cost_usd_total{F}[STEPs]))`},

	{ID: "placements", Group: "Placement", Title: "Placement decisions", Source: "nebula_provision_attempts_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"provider", "capacity_type"},
		Description: "Pods placed in each interval, by where they landed. The capacity type split is the cost question: a slide from Spot to OnDemand is a regression with no error anywhere.",
		expr:        `sum by (provider, capacity_type) (increase(nebula_provision_attempts_total{F,result="allocated"}[STEPs]))`},
	{ID: "placement_wait_p95", Group: "Placement", Title: "Placement wait duration, p95", Source: "nebula_placement_wait_duration_seconds", Unit: UnitSeconds, Legend: []string{"provider"}, Dims: candidateDims,
		Description: "How long a Pod sat gated, from creation to the gate coming off once capacity was committed, by where it was placed.",
		expr:        p95("nebula_placement_wait_duration_seconds")},
	{ID: "skips", Group: "Placement", Title: "Candidate skips by reason", Source: "nebula_placement_candidate_skips_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"reason"},
		Description: "Candidates placement passed over in each interval, by why (blocked after a failure, not offered, and so on): failover at work. A Pod still placed elsewhere is fine; Deferrals is the one to watch.",
		expr:        `sum by (reason) (increase(nebula_placement_candidate_skips_total{F}[STEPs]))`},
	// Deferrals carry pool and reason, not a provider, so the provider filter does not apply.
	{ID: "deferrals", Group: "Placement", Title: "Placement deferrals by reason", Source: "nebula_placement_deferrals_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"reason"},
		Description: "Placement passes that left a Pod gated, in each interval, by why no candidate could take it. Empty is healthy; the reason says what to fix.",
		expr:        `sum by (reason) (increase(nebula_placement_deferrals_total[STEPs]))`},

	{ID: "provision_duration_p95", Group: "Provisioning", Title: "Provision duration, p95", Source: "nebula_provision_duration_seconds", Unit: UnitSeconds, Legend: []string{"provider"}, Dims: candidateDims,
		Description: "The provider's Provision call alone. What lands here is provider-specific: AWS sweeps a region's zones inside it, Modal builds the image.",
		expr:        p95("nebula_provision_duration_seconds")},
	{ID: "instance_ready_p95", Group: "Provisioning", Title: "Instance ready duration, p95", Source: "nebula_instance_ready_duration_seconds", Unit: UnitSeconds, Legend: []string{"provider"}, Dims: candidateDims,
		Description: "From the start of provisioning to the instance first reporting Running: queueing, a node launch, image pull and boot.",
		expr:        p95("nebula_instance_ready_duration_seconds")},
	{ID: "provision_failures", Group: "Provisioning", Title: "Provision failures by reason", Source: "nebula_provision_failures_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"reason"},
		Description: "Failed provision calls in each interval, by cause. Capacity is normal on a busy provider and failover moves on; sustained auth, quota or other is not.",
		expr:        `sum by (reason) (increase(nebula_provision_failures_total{F}[STEPs]))`},
	{ID: "teardown_p95", Group: "Provisioning", Title: "Teardown duration, p95", Source: "nebula_teardown_duration_seconds", Unit: UnitSeconds, Legend: []string{"provider"}, Dims: candidateDims,
		Description: "From a Pod's deletion request to its NodeClaim's release: graceful termination, the provider's terminate and the backstop. A rising tail is a teardown stuck on its finalizer.",
		expr:        p95("nebula_teardown_duration_seconds")},

	// Reflections are the kubernetes provider's alone and carry a cluster, not a provider.
	{ID: "reflections", Group: "Other", Title: "Reflections by result", Source: "nebula_reflections_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"cluster", "result"},
		Description: "Home-cluster Secrets and ConfigMaps copied to each target cluster, in each interval. Sustained failed leaves copies stale; refused is a same-named object there that is not a copy, left alone.",
		expr:        `sum by (cluster, result) (increase(nebula_reflections_total[STEPs]))`},
	{ID: "auth_failures", Group: "Other", Title: "Provider auth failures", Source: "nebula_provider_auth_failures_total", Unit: UnitCount, Stacked: true, Buckets: true, ZeroFill: true, Legend: []string{"provider"},
		Description: "Provider calls refused for credentials or permissions, in each interval. Any is worth a look; the Providers page says whether a provider is refusing now.",
		expr:        `sum by (provider) (increase(nebula_provider_auth_failures_total{F}[STEPs]))`},
}

// ChartByID finds a chart, or reports false.
func ChartByID(id string) (Chart, bool) {
	for _, c := range Charts {
		if c.ID == id {
			return c, true
		}
	}
	return Chart{}, false
}

// providerName bounds the one value a caller splices into PromQL. Provider names are registry
// keys (aws, modal, runpod, kubernetes), so anything else is an injection, not a typo.
var providerName = regexp.MustCompile(`^[a-z0-9][a-z0-9-]{0,62}$`)

// ValidProvider reports whether name may be used as a provider filter.
func ValidProvider(name string) bool { return providerName.MatchString(name) }

// Expr renders c for a range query at step. The rate window is at least two steps so every point
// spans two samples, and at least 2m so a 30s scrape still has four.
func (c Chart) Expr(providerFilter string, step time.Duration) string {
	win := 2 * step
	if win < 2*time.Minute {
		win = 2 * time.Minute
	}
	w := strconv.Itoa(int(win.Seconds())) + "s"
	f := ""
	if providerFilter != "" {
		f = `provider="` + providerFilter + `"`
	}
	e := strings.ReplaceAll(c.expr, "[W]", "["+w+"]")
	e = strings.ReplaceAll(e, "STEP", strconv.Itoa(int(step.Seconds())))
	// A subquery's resolution: 60 samples an interval, never finer than a 30s scrape, so a 7d
	// chart's 6h bars cost Prometheus no more than a 1h chart's.
	e = strings.ReplaceAll(e, "RES", strconv.Itoa(int(max(step/60, 30*time.Second).Seconds())))
	// {F} alone becomes {} or {provider="x"}; {F,...} must not leave a leading comma.
	e = strings.ReplaceAll(e, "{F,", "{"+f+sep(f))
	return strings.ReplaceAll(e, "{F}", "{"+f+"}")
}

func sep(f string) string {
	if f == "" {
		return ""
	}
	return ","
}

// Series is one line on a chart.
type Series struct {
	Labels map[string]string `json:"labels"`
	// Points are [unix seconds, value]. NaN and Inf are dropped: a quantile over no observations
	// is NaN, and encoding/json refuses it.
	Points [][2]float64 `json:"points"`
}

// Client is a minimal Prometheus HTTP API client.
type Client struct {
	base *url.URL
	http *http.Client
}

func New(rawURL string) (*Client, error) {
	u, err := url.Parse(rawURL)
	if err != nil || u.Scheme == "" || u.Host == "" {
		return nil, fmt.Errorf("prometheus url %q: want scheme://host[:port][/path]", rawURL)
	}
	return &Client{base: u, http: &http.Client{Timeout: 15 * time.Second}}, nil
}

type apiResponse struct {
	Status    string `json:"status"`
	ErrorType string `json:"errorType"`
	Error     string `json:"error"`
	Data      struct {
		ResultType string `json:"resultType"`
		Result     []struct {
			Metric map[string]string `json:"metric"`
			Value  []any             `json:"value"`
			Values [][]any           `json:"values"`
		} `json:"result"`
	} `json:"data"`
}

// QueryRange evaluates expr over [start, end] at step.
func (c *Client) QueryRange(ctx context.Context, expr string, start, end time.Time, step time.Duration) ([]Series, error) {
	q := url.Values{
		"query": {expr},
		"start": {strconv.FormatInt(start.Unix(), 10)},
		"end":   {strconv.FormatInt(end.Unix(), 10)},
		"step":  {strconv.Itoa(int(step.Seconds()))},
	}
	r, err := c.do(ctx, "api/v1/query_range", q)
	if err != nil {
		return nil, err
	}
	out := make([]Series, 0, len(r.Data.Result))
	for _, res := range r.Data.Result {
		s := Series{Labels: res.Metric, Points: make([][2]float64, 0, len(res.Values))}
		for _, v := range res.Values {
			if p, ok := point(v); ok {
				s.Points = append(s.Points, p)
			}
		}
		out = append(out, s)
	}
	return out, nil
}

// Query evaluates expr at now and returns each series' value.
func (c *Client) Query(ctx context.Context, expr string) ([]Series, error) {
	r, err := c.do(ctx, "api/v1/query", url.Values{"query": {expr}})
	if err != nil {
		return nil, err
	}
	out := make([]Series, 0, len(r.Data.Result))
	for _, res := range r.Data.Result {
		s := Series{Labels: res.Metric, Points: [][2]float64{}}
		if p, ok := point(res.Value); ok {
			s.Points = append(s.Points, p)
		}
		out = append(out, s)
	}
	return out, nil
}

func (c *Client) do(ctx context.Context, path string, q url.Values) (*apiResponse, error) {
	u := c.base.JoinPath(path)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, u.String(), strings.NewReader(q.Encode()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	resp, err := c.http.Do(req)
	if err != nil {
		return nil, fmt.Errorf("prometheus: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	var r apiResponse
	if err := json.NewDecoder(resp.Body).Decode(&r); err != nil {
		return nil, fmt.Errorf("prometheus: %s: decode: %w", resp.Status, err)
	}
	if r.Status != "success" {
		return nil, fmt.Errorf("prometheus: %s: %s", r.ErrorType, r.Error)
	}
	return &r, nil
}

func point(v []any) ([2]float64, bool) {
	if len(v) != 2 {
		return [2]float64{}, false
	}
	ts, ok := v[0].(float64)
	if !ok {
		return [2]float64{}, false
	}
	s, ok := v[1].(string)
	if !ok {
		return [2]float64{}, false
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
		return [2]float64{}, false
	}
	return [2]float64{ts, f}, true
}
