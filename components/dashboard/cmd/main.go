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

// Command dashboard serves Nebula's web dashboard: the cluster's NodeClaims, NodePools, providers
// and waiting Pods live from the API server, and the manager's metrics from Prometheus when one is
// configured. Read-only, and unauthenticated on purpose: see the component README.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/selection"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/client"
	ctrlconfig "sigs.k8s.io/controller-runtime/pkg/client/config"
	"sigs.k8s.io/yaml"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
	"github.com/InftyAI/Nebula/components/dashboard/internal/opencost"
	"github.com/InftyAI/Nebula/components/dashboard/internal/prom"
	"github.com/InftyAI/Nebula/components/dashboard/internal/server"
	"github.com/InftyAI/Nebula/components/dashboard/internal/view"
	"github.com/InftyAI/Nebula/components/dashboard/internal/web"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/provider/catalog"
)

func main() {
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	if err := run(log); err != nil {
		log.Error("dashboard exiting", "err", err)
		os.Exit(1)
	}
}

func run(log *slog.Logger) error {
	var listen, healthListen, promURL, clustersPath, openCost string
	flag.StringVar(&listen, "listen", "127.0.0.1:8080",
		"Address to serve the dashboard on. Loopback, so kubectl port-forward reaches it and no other Pod does.")
	flag.StringVar(&healthListen, "health-listen", ":8081",
		"Address for /healthz alone, for the kubelet's probes, which arrive on the Pod IP. Empty disables it.")
	flag.StringVar(&promURL, "prometheus-url", "",
		"Prometheus that scrapes the Nebula manager, e.g. http://prometheus-operated.monitoring:9090. "+
			"Empty disables the charts and provider auth state; the live views still work.")
	flag.StringVar(&clustersPath, "kubernetes-clusters", "",
		"The kubernetes provider's cluster table, the file the manager's --kubernetes-clusters reads. "+
			"A missing file means no clusters, since the ConfigMap is optional.")
	flag.StringVar(&openCost, "opencost", "",
		"OpenCost per kubernetes-provider cluster, as cluster=url pairs (e.g. "+
			"use1=http://opencost.opencost.svc:9003). Prices those instances, which Nebula does not; "+
			"empty leaves them untracked.")
	flag.Parse()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv := &server.Server{Frontend: web.Handler(), Log: log, Now: time.Now}
	if promURL != "" {
		c, err := prom.New(promURL)
		if err != nil {
			return err
		}
		srv.Prom = c
	}
	clusters, err := loadClusters(clustersPath)
	if err != nil {
		return err
	}
	srv.Clusters = clusters
	if openCost != "" {
		urls, err := opencost.Parse(openCost)
		if err != nil {
			return err
		}
		srv.OpenCost = opencost.New(urls, log)
		first, cancel := context.WithTimeout(ctx, 90*time.Second)
		srv.OpenCost.Refresh(first)
		cancel()
		// OpenCost's own data moves every minute or so; five keeps its query load light.
		go srv.OpenCost.Run(ctx, 5*time.Minute)
	}
	cat, err := catalog.Load()
	if err != nil {
		return err
	}
	srv.Offerings = map[string][]provider.Offering{}
	for _, name := range []string{provider.ProviderAWS, provider.ProviderModal, provider.ProviderRunPod} {
		srv.Offerings[name] = cat.Offerings(name)
	}
	// The kubernetes provider's EKS nodes are AWS instances, so AWS list prices are its reference
	// prices; what its instances actually cost is OpenCost's.
	srv.Offerings[provider.ProviderKubernetes] = cat.Offerings(provider.ProviderAWS)

	reader, err := startCache(ctx, log)
	if err != nil {
		return err
	}
	srv.Reader = reader

	hs := &http.Server{Addr: listen, Handler: srv.Handler(), ReadHeaderTimeout: 10 * time.Second}
	servers := []*http.Server{hs}
	if healthListen != "" {
		servers = append(servers, &http.Server{
			Addr: healthListen, Handler: server.HealthHandler(), ReadHeaderTimeout: 10 * time.Second,
		})
	}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		for _, s := range servers {
			_ = s.Shutdown(shutdown)
		}
	}()
	log.Info("serving dashboard", "listen", listen, "health", healthListen,
		"prometheus", promURL != "", "clusters", len(clusters))
	errs := make(chan error, len(servers))
	for _, s := range servers {
		go func() { errs <- s.ListenAndServe() }()
	}
	// The first to stop ends the process: a dashboard whose health listener died would pass no probe
	// and be restarted anyway, and one whose data listener died would pass them while serving nothing.
	if err := <-errs; err != nil && !errors.Is(err, http.ErrServerClosed) {
		return err
	}
	return nil
}

// startCache watches only what the dashboard shows: Nebula's own Pods and virtual Nodes, not every
// Pod and Node in the cluster, which on a large cluster would dwarf the rest of the process.
func startCache(ctx context.Context, log *slog.Logger) (client.Reader, error) {
	cfg, err := ctrlconfig.GetConfig()
	if err != nil {
		return nil, err
	}
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		return nil, err
	}
	if err := names.AddToScheme(scheme); err != nil {
		return nil, err
	}
	hasProvider, err := labels.NewRequirement(names.ProviderLabel, selection.Exists, nil)
	if err != nil {
		return nil, err
	}
	c, err := cache.New(cfg, cache.Options{
		Scheme: scheme,
		ByObject: map[client.Object]cache.ByObject{
			&corev1.Pod{}:  {Label: labels.SelectorFromSet(labels.Set{names.EnabledLabel: "true"})},
			&corev1.Node{}: {Label: labels.NewSelector().Add(*hasProvider)},
		},
	})
	if err != nil {
		return nil, err
	}
	// Informers start lazily on first List; asking for each up front makes the first page load
	// wait on the sync here, where a missing CRD or RBAC rule fails the start instead.
	watched := []client.Object{&nebulav1alpha1.NodeClaim{}, &nebulav1alpha1.NodePool{}, &corev1.Pod{}, &corev1.Node{}}
	for _, obj := range watched {
		if _, err := c.GetInformer(ctx, obj); err != nil {
			return nil, fmt.Errorf("watching %T: %w", obj, err)
		}
	}
	go func() {
		if err := c.Start(ctx); err != nil {
			log.Error("cache stopped", "err", err)
		}
	}()
	syncCtx, cancel := context.WithTimeout(ctx, 2*time.Minute)
	defer cancel()
	if !c.WaitForCacheSync(syncCtx) {
		return nil, errors.New("cache did not sync: check the dashboard's RBAC and that Nebula's CRDs are installed")
	}
	return c, nil
}

func loadClusters(path string) ([]view.Cluster, error) {
	if path == "" {
		return nil, nil
	}
	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	var cfg struct {
		Clusters []view.Cluster `json:"clusters"`
	}
	if err := yaml.Unmarshal(raw, &cfg); err != nil {
		return nil, fmt.Errorf("parsing %s: %w", path, err)
	}
	return cfg.Clusters, nil
}
