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

package server

import (
	"compress/gzip"
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
	"github.com/InftyAI/Nebula/components/dashboard/internal/prom"
	"github.com/InftyAI/Nebula/components/dashboard/internal/view"
)

var now = time.Unix(1_800_000_000, 0)

func newServer(t *testing.T, promHandler http.HandlerFunc) *Server {
	t.Helper()
	scheme := runtime.NewScheme()
	_ = clientgoscheme.AddToScheme(scheme)
	_ = names.AddToScheme(scheme)
	gate := []corev1.PodSchedulingGate{{Name: names.ProviderSelectionGate}}
	reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(
		&nebulav1alpha1.NodeClaim{
			ObjectMeta: metav1.ObjectMeta{Name: "nc-a"},
			Spec:       nebulav1alpha1.NodeClaimSpec{Provider: "aws"},
			Status:     nebulav1alpha1.NodeClaimStatus{Phase: nebulav1alpha1.NodeClaimAllocated, PriceUSDPerHour: "24"},
		},
		&corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: "nebula", Namespace: "ns", Labels: map[string]string{names.EnabledLabel: "true"}},
			Spec:       corev1.PodSpec{SchedulingGates: gate},
		},
		// Gated by someone else's controller, not opted into Nebula: not ours to show.
		&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "ns"}, Spec: corev1.PodSpec{SchedulingGates: gate}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "nebula-aws", Labels: map[string]string{names.ProviderLabel: "aws"}}},
		&corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "worker-1"}},
	).Build()
	s := &Server{
		Reader:   reader,
		Frontend: http.NotFoundHandler(),
		Log:      slog.New(slog.NewTextHandler(io.Discard, nil)),
		Now:      func() time.Time { return now },
	}
	if promHandler != nil {
		ps := httptest.NewServer(promHandler)
		t.Cleanup(ps.Close)
		s.Prom, _ = prom.New(ps.URL)
	}
	return s
}

func get(t *testing.T, s *Server, path string, out any) int {
	t.Helper()
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
	if out != nil {
		if err := json.Unmarshal(rec.Body.Bytes(), out); err != nil {
			t.Fatalf("%s: decoding %q: %v", path, rec.Body.String(), err)
		}
	}
	return rec.Code
}

func TestStateWithoutPrometheus(t *testing.T) {
	var snap view.Snapshot
	if code := get(t, newServer(t, nil), "/api/state", &snap); code != http.StatusOK {
		t.Fatalf("code = %d", code)
	}
	if snap.Overview.BurnUSDPerHour != 24 || snap.Overview.Waiting != 1 || snap.Waiting[0].Name != "nebula" {
		t.Errorf("overview = %+v, waiting = %+v", snap.Overview, snap.Waiting)
	}
	if len(snap.Providers) != 1 || !snap.Providers[0].Registered || snap.Providers[0].Auth != view.AuthUnknown {
		t.Errorf("providers = %+v", snap.Providers)
	}
}

func TestStateReadsAuthAndSurvivesPrometheusFailure(t *testing.T) {
	ok := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"vector","result":[{"metric":{"provider":"aws"},"value":[%d,"1"]}]}}`, now.Unix())
	})
	var snap view.Snapshot
	get(t, ok, "/api/state", &snap)
	if snap.Providers[0].Auth != view.AuthFailing {
		t.Errorf("auth = %q, want failing", snap.Providers[0].Auth)
	}

	down := newServer(t, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusInternalServerError) })
	if code := get(t, down, "/api/state", &snap); code != http.StatusOK || snap.Providers[0].Auth != view.AuthUnknown {
		t.Errorf("code = %d, auth = %q: a Prometheus outage must not fail the page", code, snap.Providers[0].Auth)
	}
}

func TestChart(t *testing.T) {
	var gotQuery, gotStep string
	s := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotQuery, gotStep = r.Form.Get("query"), r.Form.Get("step")
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"provider":"aws"},"values":[[1,"2"]]}]}}`)
	})
	var resp chartResponse
	if code := get(t, s, "/api/charts/placement_wait_p95?range=6h&provider=aws", &resp); code != http.StatusOK {
		t.Fatalf("code = %d", code)
	}
	if gotStep != "120" || resp.Step != 120 || !strings.Contains(gotQuery, `provider="aws"`) || len(resp.Series) != 1 {
		t.Errorf("step = %s, query = %s, resp = %+v", gotStep, gotQuery, resp)
	}

	for path, want := range map[string]int{
		"/api/charts/nope": http.StatusNotFound,
		`/api/charts/placement_wait_p95?provider=a"}`:  http.StatusBadRequest,
		"/api/charts/placement_wait_p95?range=forever": http.StatusOK, // falls back to 1h
		"/api/charts/placement_wait_p95?range=30m&x=1": http.StatusOK,
	} {
		if code := get(t, s, path, nil); code != want {
			t.Errorf("%s: code = %d, want %d", path, code, want)
		}
	}
}

// A per-interval chart drops a series that stayed 0 all window; a latency chart keeps its zero line.
func TestChartDropsZeroCostSeries(t *testing.T) {
	s := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[`+
			`{"metric":{"accelerator":"none"},"values":[[1,"0"]]},{"metric":{"accelerator":"l4"},"values":[[1,"3"]]}]}}`)
	})
	for chart, want := range map[string]int{"cost_by_accelerator": 1, "deferrals": 1, "placement_wait_p95": 2} {
		var resp chartResponse
		get(t, s, "/api/charts/"+chart+"?range=1h", &resp)
		if len(resp.Series) != want {
			t.Errorf("%s: %d series, want %d", chart, len(resp.Series), want)
		}
	}
}

// ?by= picks the breakdown of a duration chart; one it does not list is refused before any query.
func TestChartBy(t *testing.T) {
	var gotQuery string
	s := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotQuery = r.Form.Get("query")
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	})
	var resp chartResponse
	get(t, s, "/api/charts/instance_ready_p95?range=1h&by=capacity_type", &resp)
	if !strings.Contains(gotQuery, "sum by (le, capacity_type)") || len(resp.Chart.Legend) != 1 || resp.Chart.Legend[0] != "capacity_type" {
		t.Errorf("query %s, legend %v", gotQuery, resp.Chart.Legend)
	}
	for _, path := range []string{"/api/charts/instance_ready_p95?by=pod", "/api/charts/cost_by_provider?by=region"} {
		if code := get(t, s, path, nil); code != http.StatusBadRequest {
			t.Errorf("%s: code %d, want 400", path, code)
		}
	}
}

func TestChartWithoutPrometheus(t *testing.T) {
	var cfg configResponse
	s := newServer(t, nil)
	get(t, s, "/api/config", &cfg)
	if cfg.Prometheus || len(cfg.Charts) != 0 {
		t.Errorf("config = %+v", cfg)
	}
	if code := get(t, s, "/api/charts/placement_wait_p95", nil); code != http.StatusNotFound {
		t.Errorf("code = %d, want 404", code)
	}
}

func TestStateIsGzippedWhenAccepted(t *testing.T) {
	s := newServer(t, nil)
	req := httptest.NewRequest(http.MethodGet, "/api/state", nil)
	req.Header.Set("Accept-Encoding", "gzip, deflate")
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, req)
	if rec.Header().Get("Content-Encoding") != "gzip" {
		t.Fatalf("Content-Encoding = %q, want gzip", rec.Header().Get("Content-Encoding"))
	}
	zr, err := gzip.NewReader(rec.Body)
	if err != nil {
		t.Fatal(err)
	}
	var snap view.Snapshot
	if err := json.NewDecoder(zr).Decode(&snap); err != nil || snap.Overview.BurnUSDPerHour != 24 {
		t.Errorf("decoded %+v, err %v", snap.Overview, err)
	}

	// A client that did not ask gets plain JSON.
	var plain view.Snapshot
	if get(t, s, "/api/state", &plain); plain.Overview.BurnUSDPerHour != 24 {
		t.Errorf("plain = %+v", plain.Overview)
	}
}

func TestYAML(t *testing.T) {
	s := newServer(t, nil)
	rec := httptest.NewRecorder()
	s.Handler().ServeHTTP(rec, httptest.NewRequest(http.MethodGet, "/api/yaml/nodeclaims/nc-a", nil))
	body := rec.Body.String()
	if rec.Code != http.StatusOK || !strings.Contains(body, "kind: NodeClaim") ||
		!strings.Contains(body, "apiVersion: "+names.GroupVersion.String()) || !strings.Contains(body, "provider: aws") {
		t.Fatalf("code = %d, body:\n%s", rec.Code, body)
	}
	if strings.Contains(body, "managedFields") {
		t.Errorf("managedFields leaked into:\n%s", body)
	}
	for path, want := range map[string]int{
		"/api/yaml/nodeclaims/missing": http.StatusNotFound,
		"/api/yaml/pods/nebula":        http.StatusNotFound, // Pods are never served: their env can hold secrets
	} {
		if code := get(t, s, path, nil); code != want {
			t.Errorf("%s: code = %d, want %d", path, code, want)
		}
	}
}

func TestBucketChartUsesReadableIntervals(t *testing.T) {
	var gotStep string
	s := newServer(t, func(w http.ResponseWriter, r *http.Request) {
		_ = r.ParseForm()
		gotStep = r.Form.Get("step")
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	})
	var resp chartResponse
	get(t, s, "/api/charts/cost_by_provider?range=24h", &resp)
	if gotStep != "3600" || resp.Step != 3600 {
		t.Errorf("24h cost step = %s (resp %d), want an hour", gotStep, resp.Step)
	}
}

func TestZeroFillCoversTheWindow(t *testing.T) {
	start := time.Unix(1000, 0)
	series := []prom.Series{{Points: [][2]float64{{1060, 3}}}}
	zeroFill(series, start, start.Add(3*time.Minute), time.Minute)
	if got := fmt.Sprint(series[0].Points); got != "[[1000 0] [1060 3] [1120 0] [1180 0]]" {
		t.Errorf("points = %s", got)
	}
}

func TestMergeSeries(t *testing.T) {
	series := []prom.Series{{Labels: map[string]string{"accelerator": "l4"}, Points: [][2]float64{{60, 1}, {180, 1}}}}
	series = mergeSeries(series, prom.Series{Labels: map[string]string{"accelerator": "l4"}, Points: [][2]float64{{60, 2}, {120, 2}}})
	series = mergeSeries(series, prom.Series{Labels: map[string]string{"accelerator": "t4"}, Points: [][2]float64{{60, 3}}})
	if len(series) != 2 {
		t.Fatalf("got %d series, want l4 merged and t4 appended", len(series))
	}
	if got, want := fmt.Sprint(series[0].Points), "[[60 3] [120 2] [180 1]]"; got != want {
		t.Errorf("merged l4 = %s, want %s", got, want)
	}
}

// Viewers share a chart: repeated and concurrent requests for one chart, range and provider make
// one Prometheus query, and a different range makes its own.
func TestChartIsSharedAcrossViewers(t *testing.T) {
	var queries atomic.Int32
	s := newServer(t, func(w http.ResponseWriter, _ *http.Request) {
		queries.Add(1)
		time.Sleep(50 * time.Millisecond) // long enough for the requests below to overlap
		_, _ = fmt.Fprint(w, `{"status":"success","data":{"resultType":"matrix","result":[]}}`)
	})
	var wg sync.WaitGroup
	for range 5 {
		wg.Go(func() { get(t, s, "/api/charts/placement_wait_p95?range=24h", nil) })
	}
	wg.Wait()
	get(t, s, "/api/charts/placement_wait_p95?range=24h", nil)
	if n := queries.Load(); n != 1 {
		t.Errorf("%d queries for one chart, want 1", n)
	}
	get(t, s, "/api/charts/placement_wait_p95?range=7d", nil)
	if n := queries.Load(); n != 2 {
		t.Errorf("%d queries after a second range, want 2", n)
	}
}

// The health listener sits on the Pod IP, where other Pods reach it, so it serves /healthz and
// nothing the loopback-only API does.
func TestHealthHandlerServesNoData(t *testing.T) {
	h := HealthHandler()
	for path, want := range map[string]int{
		"/healthz": http.StatusOK, "/api/state": http.StatusNotFound, "/": http.StatusNotFound,
		"/api/yaml/nodepools/p": http.StatusNotFound,
	} {
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, httptest.NewRequest(http.MethodGet, path, nil))
		if rec.Code != want {
			t.Errorf("%s: code %d, want %d", path, rec.Code, want)
		}
	}
}
