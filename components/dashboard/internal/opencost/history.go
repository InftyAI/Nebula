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
	"net/url"
	"time"
)

// History is held in memory and charts read only that: OpenCost takes seconds per day of steps
// (34s for a day of 5m steps on the host), far too slow to ask on each chart load. Startup
// backfills it a chunk at a time; each refresh then re-reads only the newest steps, which
// OpenCost may still be revising.

// tier is history at one resolution. 5m only for the ranges whose bars need it; 1h beyond.
type tier struct {
	step, keep, tail, chunk time.Duration
	cost                    map[string]map[int64]map[Dims]float64 // cluster -> step start -> USD in it
	from                    map[string]time.Time                  // oldest step backfilled, per cluster
	// at is when each cluster's newest step was read: that step is still open, so it holds the
	// cost only up to then, and Cost prorates it over that span, not the whole step.
	at map[string]time.Time
}

func newTiers() []*tier {
	mk := func(step, keep, tail, chunk time.Duration) *tier {
		return &tier{step: step, keep: keep, tail: tail, chunk: chunk,
			cost: map[string]map[int64]map[Dims]float64{}, from: map[string]time.Time{}, at: map[string]time.Time{}}
	}
	return []*tier{
		mk(5*time.Minute, 6*time.Hour, 30*time.Minute, 6*time.Hour),
		mk(time.Hour, 7*24*time.Hour, 2*time.Hour, 24*time.Hour),
	}
}

// chunkPause spaces backfill queries, so a restart is not a burst on each cluster's Prometheus.
const chunkPause = 2 * time.Second

// backfill loads every tier for every cluster, newest chunk first so recent charts fill soonest.
// A chunk that keeps failing ends that tier's backfill: what loaded is still served, and older
// bars stay blank rather than wrong.
func (s *Store) backfill(ctx context.Context) {
	for cluster, base := range s.clusters {
		go func() {
			defer s.backfilled.Add(1) // a tier given up on counts as done: nothing more will load
			for _, t := range s.hist {
				now := time.Now()
				for end := now.Truncate(t.step).Add(t.step); end.After(now.Add(-t.keep)); end = end.Add(-t.chunk) {
					if !s.loadRetrying(ctx, cluster, base, t, end.Add(-t.chunk), end) {
						break
					}
					select {
					case <-ctx.Done():
						return
					case <-time.After(chunkPause):
					}
				}
			}
		}()
	}
}

// Backfilled reports whether every cluster's history has loaded as far as it will. Until then a
// chart's OpenCost part is partial and must not be cached or read as the window's total.
func (s *Store) Backfilled() bool {
	return s == nil || int(s.backfilled.Load()) >= len(s.clusters)
}

func (s *Store) loadRetrying(ctx context.Context, cluster string, base *url.URL, t *tier, start, end time.Time) bool {
	for attempt := 1; ; attempt++ {
		err := s.load(ctx, cluster, base, t, start, end)
		if err == nil {
			return true
		}
		s.log.Warn("backfilling OpenCost history", "cluster", cluster, "step", t.step, "start", start, "attempt", attempt, "err", err)
		if attempt == 3 {
			return false
		}
		select {
		case <-ctx.Done():
			return false
		case <-time.After(30 * time.Second):
		}
	}
}

// refreshHistory re-reads each tier's newest steps. A failure keeps what is held.
func (s *Store) refreshHistory(ctx context.Context) {
	for cluster, base := range s.clusters {
		go func() {
			for _, t := range s.hist {
				end := time.Now().Truncate(t.step).Add(t.step)
				if err := s.load(ctx, cluster, base, t, end.Add(-t.tail), end); err != nil {
					s.log.Warn("refreshing OpenCost history; keeping what is held", "cluster", cluster, "step", t.step, "err", err)
				}
			}
		}()
	}
}

// load replaces t's steps in [start, end) for cluster with what OpenCost reports now. A step with
// no Nebula Pod comes back absent, so the span is cleared first, or a stale cost would linger.
func (s *Store) load(ctx context.Context, cluster string, base *url.URL, t *tier, start, end time.Time) error {
	sets, err := s.query(ctx, base, url.Values{"window": {fmt.Sprintf("%d,%d", start.Unix(), end.Unix())},
		"aggregate": {"pod"}, "accumulate": {"false"}, "step": {t.step.String()}})
	if err != nil {
		return err
	}
	got := map[int64]map[Dims]float64{}
	for _, set := range sets {
		for _, a := range set {
			if !a.nebula() {
				continue
			}
			k := a.Start.Truncate(t.step).Unix()
			if got[k] == nil {
				got[k] = map[Dims]float64{}
			}
			got[k][s.dimsOf(cluster, a)] += max(a.TotalCost, 0)
		}
	}

	now := time.Now()
	s.histMu.Lock()
	defer s.histMu.Unlock()
	held := t.cost[cluster]
	if held == nil {
		held = map[int64]map[Dims]float64{}
		t.cost[cluster] = held
	}
	for k := range held {
		if k >= start.Unix() && k < end.Unix() || k < now.Add(-t.keep).Unix() {
			delete(held, k)
		}
	}
	for k, v := range got {
		held[k] = v
	}
	if from, ok := t.from[cluster]; !ok || start.Before(from) {
		t.from[cluster] = start
	}
	if end.After(now) {
		t.at[cluster] = now
	}
	return nil
}

// Cost is what every real Nebula Pod cost in [from, to), across all clusters, by what it ran on.
// Each cluster answers from its finest tier backfilled back to from. ok is false when no cluster
// holds any of the span yet (startup), so a chart leaves it blank rather than drawing $0.
func (s *Store) Cost(from, to time.Time) (usd map[Dims]float64, ok bool) {
	if s == nil {
		return nil, false
	}
	s.histMu.RLock()
	defer s.histMu.RUnlock()
	usd = map[Dims]float64{}
	for cluster := range s.clusters {
		t := s.tierFor(cluster, from)
		if t == nil {
			continue
		}
		ok = true
		held, at := t.cost[cluster], t.at[cluster]
		for st := from.Truncate(t.step); st.Before(to); st = st.Add(t.step) {
			end := st.Add(t.step)
			if !at.IsZero() && end.After(at) {
				end = at
			}
			span := end.Sub(st)
			overlap := minTime(to, end).Sub(maxTime(from, st))
			if span <= 0 || overlap <= 0 {
				continue
			}
			for d, v := range held[st.Unix()] {
				usd[d] += v * float64(overlap) / float64(span)
			}
		}
	}
	return usd, ok
}

// tierFor is the finest tier cluster has backfilled back to from; failing that, the one reaching
// furthest back, so a span only partly loaded still shows what is held.
func (s *Store) tierFor(cluster string, from time.Time) *tier {
	var best *tier
	for _, t := range s.hist {
		f, ok := t.from[cluster]
		if !ok {
			continue
		}
		if !f.After(from) {
			return t
		}
		if best == nil || f.Before(best.from[cluster]) {
			best = t
		}
	}
	return best
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

func maxTime(a, b time.Time) time.Time {
	if a.After(b) {
		return a
	}
	return b
}
