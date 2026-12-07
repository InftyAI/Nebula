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

package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/InftyAI/Nebula/components/logship/internal/emit"
	"github.com/InftyAI/Nebula/components/logship/internal/provider"
	"github.com/InftyAI/Nebula/components/logship/internal/ship"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	nebulaprovider "github.com/InftyAI/Nebula/pkg/provider"
)

func podLabels() map[string]string {
	return map[string]string{
		"app":                        "sandbox",
		"example.com/org-id":         "org-1",
		"example.com/team-id":        "team-2",
		"example.com/experiment-id":  "exp-3",
		"pod-template-hash":          "7d9f",
		"example.com/something-else": "kept",
	}
}

func TestRecordCarriesEveryPodLabel(t *testing.T) {
	// The tenant keys are never read here — they are the consumer's, and it reads them off the record.
	// Copying the map wholesale is what keeps that true without this package knowing a key.
	inst := supervise.Instance{Pod: "pod-a", Labels: podLabels()}
	format := ship.Record{Pod: inst.Pod, Labels: inst.Labels}.Formatter()

	msg := format(ship.Line{Data: "hello", At: time.Unix(0, 0), Cursor: "1-0"})
	var rec struct {
		Log        string `json:"log"`
		Kubernetes struct {
			PodName string            `json:"pod_name"`
			Labels  map[string]string `json:"labels"`
		} `json:"kubernetes"`
	}
	if err := json.Unmarshal([]byte(msg), &rec); err != nil {
		t.Fatalf("record is not JSON: %v\n%s", err, msg)
	}
	if rec.Kubernetes.PodName != "pod-a" {
		t.Errorf("pod_name = %q", rec.Kubernetes.PodName)
	}
	if len(rec.Kubernetes.Labels) != len(podLabels()) {
		t.Fatalf("%d labels, want all %d of the Pod's", len(rec.Kubernetes.Labels), len(podLabels()))
	}
	if rec.Kubernetes.Labels["pod-template-hash"] != "7d9f" {
		t.Error("a label unrelated to tenancy was dropped")
	}

	// The nested envelope is what keeps the line out of the hidden `private` category.
	var inner struct {
		Level    string `json:"level"`
		Category string `json:"category"`
		Message  string `json:"message"`
	}
	if err := json.Unmarshal([]byte(rec.Log), &inner); err != nil {
		t.Fatalf("log is not nested JSON: %v", err)
	}
	if inner.Category != ship.CategoryUser || inner.Message != "hello" {
		t.Fatalf("inner = %+v", inner)
	}
}

// stub is a log provider with one stream, whose instances have already ended. owns, when set,
// answers Owns; nil confirms every instance.
type stub struct {
	reserved int
	owns     func(id, claim string) error
	asked    int
}

func (s *stub) Owns(_ context.Context, id, claim string) error {
	s.asked++
	if s.owns == nil {
		return nil
	}
	return s.owns(id, claim)
}

func (s *stub) Streams() []string { return []string{"stdout"} }

func (s *stub) Source(_, stream string) (ship.Source, error) {
	if stream != "stdout" {
		return nil, fmt.Errorf("no stream %q", stream)
	}
	return endedStream{}, nil
}

func (s *stub) Reserve(instances int) error { s.reserved = instances; return nil }
func (s *stub) Close() error                { return nil }

type endedStream struct{}

func (endedStream) Follow(context.Context, string, func(ship.Batch) error) error { return nil }

// newTestFleet wires a fleet exactly as newFleet does, so what is under test is the routing rather
// than a rebuilt copy of it.
func newTestFleet(t *testing.T, set *provider.Set) (*fleet, *[]string) {
	t.Helper()

	var errs []string
	f := &fleet{
		ctx:  context.Background(),
		set:  set,
		sink: emit.New(io.Discard),
		errf: func(msg string, _ ...any) { errs = append(errs, msg) },
		logf: func(string, ...any) {},
	}
	f.sup = supervise.New(context.Background(), supervise.Config{Streams: f.streams, Build: f.build})
	t.Cleanup(f.sup.Shutdown)
	return f, &errs
}

func TestAnInstanceOnAnUnknownProviderIsNotShipped(t *testing.T) {
	// Nebula gaining a provider before this build does. Nothing can read the instance, and the only
	// other symptom is a run whose logs never arrive.
	f, errs := newTestFleet(t, provider.NewSet())

	f.Ensure(supervise.Instance{Provider: "gcp", ID: "i-0abc", Pod: "exp-1-sandbox-0"})

	if len(*errs) == 0 {
		t.Error("an unreadable instance was skipped without a word")
	}
	if st := f.sup.Stats(); st.Started != 0 {
		t.Errorf("the fleet started %d instances it has no provider for", st.Started)
	}
}

func TestAnUnsupportedProviderIsReportedOnceNotAsAnError(t *testing.T) {
	// A multi-region cluster has many Pods on providers logship knowingly skips; an ERROR per event
	// and resync for each buries the real ones.
	f, errs := newTestFleet(t, provider.NewSet())
	var notes []string
	f.logf = func(msg string, _ ...any) { notes = append(notes, msg) }

	inst := supervise.Instance{Provider: nebulaprovider.ProviderKubernetes, ID: "uid-1", Pod: "exp-1-sandbox-0"}
	f.Ensure(inst)
	f.Ensure(inst)

	if len(*errs) != 0 {
		t.Errorf("an unsupported provider was reported as an error: %v", *errs)
	}
	if len(notes) != 1 {
		t.Errorf("%d notes for one instance, want 1", len(notes))
	}
	if st := f.sup.Stats(); st.Started != 0 {
		t.Errorf("the fleet started %d unsupported instances", st.Started)
	}

	// A new incarnation of the Pod is a new instance, so it is said again.
	f.Forget(inst.Ref())
	f.Ensure(inst)
	if len(notes) != 2 {
		t.Errorf("%d notes after Forget, want 2", len(notes))
	}
}

func TestRoomIsMadeBeforeTheStreamsOpen(t *testing.T) {
	// Reserve has to run before Ensure, not after: for Modal a connection added once the streams are
	// queued cannot take them over, and gRPC-go queues them silently. See fleet.Ensure.
	p := &stub{}
	set := provider.NewSet()
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) { return p, nil })
	f, _ := newTestFleet(t, set)

	f.Ensure(supervise.Instance{Provider: nebulaprovider.ProviderModal, ID: "sb-1", Pod: "p"})

	if p.reserved != 1 {
		t.Errorf("reserved for %d instances, want the one being added", p.reserved)
	}
}

func TestBuildRejectsAStreamTheProviderDoesNotHave(t *testing.T) {
	// The supervisor names streams with strings, so a typo has to fail loudly rather than open
	// something that ships nothing.
	set := provider.NewSet()
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) { return &stub{}, nil })
	f, _ := newTestFleet(t, set)

	inst := supervise.Instance{Provider: nebulaprovider.ProviderModal, ID: "sb-1"}
	if _, err := f.build(inst, "stdlog"); err == nil {
		t.Fatal("build accepted a stream the provider does not have")
	}
}

func TestBuildShipsNothingFromAnInstanceItsClaimDoesNotOwn(t *testing.T) {
	// The id came from an annotation the Pod's owner can edit: one naming another tenant's sandbox
	// must not get a Source, whatever else is right about it.
	p := &stub{owns: func(id, claim string) error {
		return fmt.Errorf("sandbox %s is not %s's: %w", id, claim, provider.ErrNotOwned)
	}}
	set := provider.NewSet()
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) { return p, nil })
	f, errs := newTestFleet(t, set)

	inst := supervise.Instance{Provider: nebulaprovider.ProviderModal, ID: "sb-victim", Claim: "team-x-job"}
	if _, err := f.build(inst, "stdout"); !errors.Is(err, provider.ErrNotOwned) {
		t.Fatalf("build = %v, want ErrNotOwned", err)
	}
	if len(*errs) != 1 {
		t.Errorf("%d errors reported, want the one saying why nothing ships", len(*errs))
	}
}

func TestOwnershipIsAskedOncePerInstance(t *testing.T) {
	// Two streams and every restart build again; the provider call is not worth repeating once it
	// said yes, and a new incarnation is asked afresh.
	p := &stub{}
	set := provider.NewSet()
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) { return p, nil })
	f, _ := newTestFleet(t, set)

	inst := supervise.Instance{Provider: nebulaprovider.ProviderModal, ID: "sb-1", Claim: "ns-p"}
	for range 3 {
		if _, err := f.build(inst, "stdout"); err != nil {
			t.Fatal(err)
		}
	}
	if p.asked != 1 {
		t.Errorf("asked %d times, want 1", p.asked)
	}
	f.Forget(inst.Ref())
	if _, err := f.build(inst, "stdout"); err != nil {
		t.Fatal(err)
	}
	if p.asked != 2 {
		t.Errorf("asked %d times after Forget, want 2", p.asked)
	}
}

func TestAFailedOwnershipCheckIsRetriedNotCached(t *testing.T) {
	// The provider being unreachable says nothing about the instance: the build fails, the
	// supervisor retries it, and the next answer is asked for again.
	calls := 0
	p := &stub{owns: func(string, string) error {
		calls++
		if calls == 1 {
			return errors.New("unavailable")
		}
		return nil
	}}
	set := provider.NewSet()
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) { return p, nil })
	f, errs := newTestFleet(t, set)

	inst := supervise.Instance{Provider: nebulaprovider.ProviderModal, ID: "sb-1", Claim: "ns-p"}
	if _, err := f.build(inst, "stdout"); err == nil {
		t.Fatal("build succeeded while the provider could not answer")
	}
	if len(*errs) != 0 {
		t.Errorf("an outage was reported as a foreign instance: %v", *errs)
	}
	if _, err := f.build(inst, "stdout"); err != nil {
		t.Fatalf("retry: %v", err)
	}
}
