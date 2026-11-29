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

package opencost

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"
	"time"

	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
)

// A trimmed real response: one real Pod, the claim's placeholder on the virtual node, and the
// __idle__ row, which has no Pod.
const resp = `{"code":200,"data":[{
 "org-a-train-0":{"properties":{"namespace":"org-a","pod":"org-a-train-0","node":"ip-10-0-0-1"},
   "start":"2026-11-28T20:30:00Z","end":"2026-11-28T21:00:00Z","totalCost":%s},
 "train-0":{"properties":{"namespace":"org-a","pod":"train-0","node":"nebula-kubernetes"},
   "start":"2026-11-28T20:30:00Z","end":"2026-11-28T21:00:00Z","totalCost":0.16},
 "__idle__":{"properties":{},"start":"2026-11-28T20:00:00Z","end":"2026-11-28T21:00:00Z","totalCost":9}}]}`

func TestStore(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/allocation/compute" || r.URL.Query().Get("aggregate") != "pod" {
			http.NotFound(w, r)
			return
		}
		_, _ = fmt.Fprintf(w, resp, "0.30") // the last hour: half an hour of running, so $0.60/h
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	s := New(map[string]*url.URL{"use1": u}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.refresh(context.Background())

	c, ok := s.Lookup("use1", "org-a", "org-a-train-0")
	if !ok || c.USDPerHour < 0.599 || c.USDPerHour > 0.601 {
		t.Errorf("real pod = %+v, %v; want $0.60/h", c, ok)
	}
	if _, ok := s.Lookup("apne1", "org-a", "org-a-train-0"); ok {
		t.Error("a pod in another cluster's OpenCost must not match")
	}
	if _, ok := s.Lookup("use1", "", ""); ok {
		t.Error("the __idle__ row is not a pod")
	}
}

func TestRefreshKeepsLastResultOnFailure(t *testing.T) {
	up := true
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if !up {
			w.WriteHeader(http.StatusBadGateway)
			_, _ = io.WriteString(w, `{"code":502,"message":"prometheus down"}`)
			return
		}
		_, _ = fmt.Fprintf(w, resp, "1.00")
	}))
	defer srv.Close()
	u, _ := url.Parse(srv.URL)
	s := New(map[string]*url.URL{"use1": u}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	s.refresh(context.Background())
	up = false
	s.refresh(context.Background())
	if c, ok := s.Lookup("use1", "org-a", "org-a-train-0"); !ok || c.USDPerHour < 1.99 || c.USDPerHour > 2.01 {
		t.Errorf("after a failed poll: %+v, %v; want the previous $2.00/h", c, ok)
	}
}

func TestParse(t *testing.T) {
	got, err := Parse("a=http://opencost.opencost:9003, b=http://x:9003")
	if err != nil || len(got) != 2 || got["b"].Host != "x:9003" {
		t.Fatalf("got %v, %v", got, err)
	}
	for _, bad := range []string{"a", "=http://x", "a=x:9003"} {
		if _, err := Parse(bad); err == nil {
			t.Errorf("Parse(%q): want error", bad)
		}
	}
	if got, err := Parse(""); err != nil || len(got) != 0 {
		t.Errorf("empty flag: %v, %v", got, err)
	}
}

func TestDimsOf(t *testing.T) {
	s := New(nil, slog.New(slog.NewTextHandler(io.Discard, nil)))
	alloc := func(pod string, labels map[string]string) allocation {
		var a allocation
		a.Properties.Namespace, a.Properties.Pod, a.Properties.Labels = "ns", pod, labels
		return a
	}
	s.Remember("c", "ns", "claimed", Dims{"t4", "Spot"})
	for _, tc := range []struct {
		name string
		a    allocation
		want Dims
	}{
		{"pod labels win", alloc("claimed", map[string]string{promLabel(names.CapacityTypeLabel): "OnDemand", promLabel(names.AcceleratorTypeLabel): "h100"}), Dims{"h100", "OnDemand"}},
		{"cpu-only pod labels", alloc("p", map[string]string{promLabel(names.CapacityTypeLabel): "Spot"}), Dims{"none", "Spot"}},
		{"claim wins over the node", alloc("claimed", map[string]string{"karpenter_sh_capacity_type": "on-demand"}), Dims{"t4", "Spot"}},
		{"gpu node", alloc("p", map[string]string{"karpenter_sh_capacity_type": "on-demand", "karpenter_k8s_aws_instance_gpu_name": "l4"}), Dims{"l4", "OnDemand"}},
		{"cpu node", alloc("p", map[string]string{"karpenter_sh_capacity_type": "spot"}), Dims{"none", "Spot"}},
		{"no node labels", alloc("p", nil), Dims{unknown, unknown}},
	} {
		if got := s.dimsOf("c", tc.a); got != tc.want {
			t.Errorf("%s: got %+v, want %+v", tc.name, got, tc.want)
		}
	}
}

func TestCost(t *testing.T) {
	s := New(map[string]*url.URL{"c": {}}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	day := time.Date(2026, 11, 29, 0, 0, 0, 0, time.UTC)
	l4 := Dims{"l4", "Spot"}
	fine, coarse := s.hist[0], s.hist[1]
	// Fine: $1 in each 5m step from 10:00, the 10:10 step still open and read at 10:12.
	fine.cost["c"] = map[int64]map[Dims]float64{}
	for m := 0; m <= 10; m += 5 {
		fine.cost["c"][day.Add(10*time.Hour+time.Duration(m)*time.Minute).Unix()] = map[Dims]float64{l4: 1}
	}
	fine.from["c"], fine.at["c"] = day.Add(10*time.Hour), day.Add(10*time.Hour+12*time.Minute)
	// Coarse: $12 in the 09:00 hour, reaching back further than fine.
	coarse.cost["c"] = map[int64]map[Dims]float64{day.Add(9 * time.Hour).Unix(): {l4: 12}}
	coarse.from["c"] = day.Add(9 * time.Hour)

	for _, tc := range []struct {
		name     string
		from, to time.Duration
		want     float64
	}{
		{"whole fine steps", 10 * time.Hour, 10*time.Hour + 10*time.Minute, 2},
		{"half a step", 10*time.Hour + 2*time.Minute + 30*time.Second, 10*time.Hour + 5*time.Minute, 0.5},
		{"the open step is spread over what it covers", 10*time.Hour + 10*time.Minute, 10*time.Hour + 11*time.Minute, 0.5},
		{"before fine's backfill falls to coarse", 9*time.Hour + 30*time.Minute, 10 * time.Hour, 6},
	} {
		got, ok := s.Cost(day.Add(tc.from), day.Add(tc.to))
		if !ok || got[l4] < tc.want-1e-9 || got[l4] > tc.want+1e-9 {
			t.Errorf("%s: got %v (ok %v), want %v", tc.name, got[l4], ok, tc.want)
		}
	}
	if _, ok := New(map[string]*url.URL{"c": {}}, slog.New(slog.NewTextHandler(io.Discard, nil))).Cost(day, day.Add(time.Hour)); ok {
		t.Error("nothing backfilled yet must read as unknown, not $0")
	}
}

func TestBackfilled(t *testing.T) {
	s := New(map[string]*url.URL{"a": {}, "b": {}}, slog.New(slog.NewTextHandler(io.Discard, nil)))
	if s.Backfilled() {
		t.Fatal("backfilled before any cluster finished")
	}
	s.backfilled.Add(1)
	if s.Backfilled() {
		t.Fatal("backfilled with one of two clusters left")
	}
	s.backfilled.Add(1)
	if !s.Backfilled() {
		t.Fatal("not backfilled with every cluster done")
	}
}
