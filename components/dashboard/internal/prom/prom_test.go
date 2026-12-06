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

package prom

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestExpr(t *testing.T) {
	for _, tc := range []struct {
		chart, provider string
		step            time.Duration
		want            string
	}{
		{"deferrals", "", 5 * time.Minute, `sum by (reason) (increase(nebula_placement_deferrals_total[300s]))`},
		{"cost_by_provider", "modal", time.Hour, `sum by (provider) (increase(nebula_cost_usd_total{provider="modal"}[3600s]))`},
	} {
		c, ok := ChartByID(tc.chart)
		if !ok {
			t.Fatalf("no chart %s", tc.chart)
		}
		if got := c.Expr(tc.provider, tc.step); got != tc.want {
			t.Errorf("%s(%q, %v)\n got %s\nwant %s", tc.chart, tc.provider, tc.step, got, tc.want)
		}
	}
}

func TestEveryChartRendersCleanly(t *testing.T) {
	seen := map[string]bool{}
	for _, c := range Charts {
		if seen[c.ID] {
			t.Errorf("duplicate chart id %s", c.ID)
		}
		seen[c.ID] = true
		c, ok := c.GroupedBy("")
		if !ok {
			t.Fatalf("%s: no default breakdown", c.ID)
		}
		for _, p := range []string{"", "aws"} {
			e := c.Expr(p, time.Minute)
			if strings.Contains(e, "{BY}") || strings.Contains(e, "{F") || strings.Contains(e, "[W]") || strings.Contains(e, "STEP") || strings.Contains(e, "RES") {
				t.Errorf("%s: placeholder left in %s", c.ID, e)
			}
			if strings.Contains(e, "{,") {
				t.Errorf("%s: leading comma in %s", c.ID, e)
			}
		}
	}
}

// A duration chart breaks down by the dimension asked for, its first by default, and refuses
// anything else: the label is spliced into PromQL.
func TestGroupedBy(t *testing.T) {
	c, _ := ChartByID("placement_wait_p95")
	for by, want := range map[string]string{"": "sum by (le, provider)", "region": "sum by (le, region)"} {
		g, ok := c.GroupedBy(by)
		if e := g.Expr("aws", time.Minute); !ok || !strings.Contains(e, want) || !strings.Contains(e, `{provider="aws"}`) {
			t.Errorf("by %q: ok %v, expr %s; want %s", by, ok, e, want)
		}
	}
	if g, _ := c.GroupedBy("accelerator"); len(g.Legend) != 1 || g.Legend[0] != "accelerator" {
		t.Errorf("legend %v, want the dimension chosen", g.Legend)
	}
	if _, ok := c.GroupedBy(`provider) or vector(1`); ok {
		t.Error("an unlisted label was accepted")
	}
	cost, _ := ChartByID("cost_by_provider")
	if _, ok := cost.GroupedBy("region"); ok {
		t.Error("a chart with no Dims accepted a breakdown")
	}
}

func TestValidProvider(t *testing.T) {
	for name, want := range map[string]bool{
		"aws": true, "runpod": true, "my-k8s": true,
		"": false, `aws"}or vector(1)`: false, "AWS": false, "-aws": false,
	} {
		if got := ValidProvider(name); got != want {
			t.Errorf("ValidProvider(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestQueryRangeDropsNonFinite(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/prom/api/v1/query_range" {
			http.NotFound(w, r)
			return
		}
		_ = r.ParseForm()
		if r.Form.Get("step") != "60" {
			t.Errorf("step = %q", r.Form.Get("step"))
		}
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[
			{"metric":{"provider":"aws"},"values":[[100,"1.5"],[160,"NaN"],[220,"+Inf"],[280,"2"]]}]}}`)
	}))
	defer srv.Close()
	c, err := New(srv.URL + "/prom")
	if err != nil {
		t.Fatal(err)
	}
	got, err := c.QueryRange(context.Background(), "up", time.Unix(0, 0), time.Unix(300, 0), time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || len(got[0].Points) != 2 || got[0].Points[1] != [2]float64{280, 2} {
		t.Errorf("got %+v", got)
	}
}

func TestQueryReportsPrometheusError(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(http.StatusBadRequest)
		_, _ = fmt.Fprint(w, `{"status":"error","errorType":"bad_data","error":"parse error"}`)
	}))
	defer srv.Close()
	c, _ := New(srv.URL)
	if _, err := c.Query(context.Background(), "("); err == nil || !strings.Contains(err.Error(), "parse error") {
		t.Errorf("err = %v", err)
	}
}

func TestNewRejectsBareHost(t *testing.T) {
	if _, err := New("prometheus:9090"); err == nil {
		t.Error("want error for a URL with no scheme")
	}
}

func TestPerIntervalAndNodeExprs(t *testing.T) {
	c, _ := ChartByID("cost_by_provider")
	if got := c.Expr("", 10*time.Minute); !strings.Contains(got, "[600s]") || strings.Contains(got, "STEP") {
		t.Errorf("want the increase over exactly the 600s interval: %s", got)
	}
	n, _ := ChartByID("instances_live")
	if got := n.Expr("modal", time.Minute); !strings.Contains(got, `nebula_nodeclaims{provider="modal",phase=~"Allocated|Bound"}`) {
		t.Errorf("want the modal Allocated claims: %s", got)
	}
	if got := n.Expr("", 6*time.Hour); !strings.Contains(got, "[21600s:360s]") {
		t.Errorf("want the peak over each 6h interval at a 6m resolution: %s", got)
	}
}
