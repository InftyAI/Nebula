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

// Package web serves the frontend built from ../../web into dist/. dist/ holds only a placeholder
// in git, so the module builds and tests with Go alone (as CI does); a binary built that way
// answers with a pointer to `make web` instead of a blank page.
package web

import (
	"embed"
	"io/fs"
	"net/http"
	"path"
	"strings"
)

//go:embed all:dist
var dist embed.FS

// Handler serves the built frontend. Paths that are not files fall back to index.html, since
// the app routes client-side: a reload on /instances must not 404.
func Handler() http.Handler {
	root, _ := fs.Sub(dist, "dist")
	if _, err := fs.Stat(root, "index.html"); err != nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			http.Error(w, "frontend not built: run `make web` in components/dashboard, then rebuild", http.StatusServiceUnavailable)
		})
	}
	files := http.FileServerFS(root)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Revalidated on every load: it names the fingerprinted bundles, so a cached copy after a
		// deploy keeps serving the previous build.
		w.Header().Set("Cache-Control", "no-cache")
		p := strings.TrimPrefix(path.Clean(r.URL.Path), "/")
		if p == "" || strings.HasPrefix(p, "api/") {
			files.ServeHTTP(w, r)
			return
		}
		if _, err := fs.Stat(root, p); err != nil {
			r = r.Clone(r.Context())
			r.URL.Path = "/"
		} else if strings.HasPrefix(p, "assets/") {
			// Vite fingerprints everything under assets/, so it can be cached for good.
			w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
		}
		files.ServeHTTP(w, r)
	})
}
