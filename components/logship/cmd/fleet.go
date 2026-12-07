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
	"errors"
	"sync"
	"time"

	"github.com/InftyAI/Nebula/components/logship/internal/emit"
	"github.com/InftyAI/Nebula/components/logship/internal/modal"
	"github.com/InftyAI/Nebula/components/logship/internal/provider"
	"github.com/InftyAI/Nebula/components/logship/internal/ship"
	"github.com/InftyAI/Nebula/components/logship/internal/supervise"
	nebulaprovider "github.com/InftyAI/Nebula/pkg/provider"
)

// register wires the log providers this build has. Adding one is this line plus its package: nothing
// else here names a provider, and nothing has to be told which one a cluster uses.
func register(set *provider.Set) {
	set.Register(nebulaprovider.ProviderModal, func() (provider.Provider, error) {
		p, err := modal.Open()
		if err != nil {
			return nil, err
		}
		return p, nil
	})
}

// unsupported are the Nebula providers logship knowingly has no backend for. Their Pods are skipped
// with one line each instead of an ERROR on every event and resync. Listed by hand on purpose: a
// provider Nebula adds later is in neither list, so it still errors until someone decides.
var unsupported = map[string]bool{
	nebulaprovider.ProviderRunPod:     true,
	nebulaprovider.ProviderCoreWeave:  true,
	nebulaprovider.ProviderLambda:     true,
	nebulaprovider.ProviderKubernetes: true,
	nebulaprovider.ProviderAWS:        true,
}

// fleet routes each instance to the provider that can read it, and is both halves of what the
// supervisor needs — the stream list and the pipeline — plus the watch's Fleet.
//
// One type because all three are the same lookup: the Pod said which provider it is on, and
// everything else follows from resolving that once.
type fleet struct {
	ctx context.Context
	set *provider.Set
	sup *supervise.Supervisor

	// sink is shared by every stream: there is one stdout. See emit.Sink.
	sink *emit.Sink

	// cursor resolves where a stream resumes. Nil means the beginning; phase 3 replaces it with the
	// checkpoint, which is why it is a function rather than a string.
	cursor func(inst supervise.Instance, stream string) string

	// Only failures are reported from here, hence errf rather than a general logger: every one of
	// them means an instance's logs are not being shipped.
	errf func(msg string, keysAndValues ...any)
	logf func(msg string, keysAndValues ...any)

	// skipped holds the instances already reported as unsupported, so each is said once. owned
	// holds the ones the provider confirmed, so Owns runs once per instance, not per stream.
	mu      sync.Mutex
	skipped map[supervise.Ref]bool
	owned   map[supervise.Ref]bool
}

// ownsTimeout bounds one Owns call. A failure is a build failure, retried with backoff.
const ownsTimeout = 30 * time.Second

// Ensure starts copying an instance, after making room for it.
//
// Ordering is the point: a provider has to reserve capacity BEFORE the streams it accounts for open.
// For Modal that is a connection, and a connection added afterwards cannot take over streams already
// queued behind HTTP/2's concurrency cap — which gRPC-go does silently rather than failing, the worst
// available failure for a log shipper. Reserving here rather than at a configured ceiling is why
// there is no fleet size to guess.
//
// Either failure skips the instance rather than shipping it: with no backend there is nothing to read
// it, and with no capacity its streams would wait forever with nothing said.
func (f *fleet) Ensure(inst supervise.Instance) {
	if unsupported[inst.Provider] {
		f.skip(inst)
		return
	}
	if !f.reserve(inst.Provider, f.sup.InstanceCount()+1) {
		f.errf("NOT shipping this instance", "provider", inst.Provider, "instance", inst.ID, "pod", inst.Pod)
		return
	}
	f.sup.Ensure(inst)
}

func (f *fleet) Forget(ref supervise.Ref) {
	f.mu.Lock()
	delete(f.skipped, ref)
	delete(f.owned, ref)
	f.mu.Unlock()
	f.sup.Forget(ref)
}

func (f *fleet) skip(inst supervise.Instance) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.skipped[inst.Ref()] {
		return
	}
	if f.skipped == nil {
		f.skipped = map[supervise.Ref]bool{}
	}
	f.skipped[inst.Ref()] = true
	f.logf("not shipping, logship has no backend for this provider",
		"provider", inst.Provider, "instance", inst.ID, "pod", inst.Pod)
}

// streams is supervise.Config.Streams: the provider's own stream names, because they are the names it
// will have to recognise again in Source.
func (f *fleet) streams(inst supervise.Instance) []string {
	p, err := f.set.Get(inst.Provider)
	if err != nil {
		// Unreachable via Ensure, which resolved the same provider first. Nothing is logged here
		// because an instance with no streams is not silent — the supervisor says so.
		return nil
	}
	return p.Streams()
}

// build is supervise.Builder: one instance and one stream into a running pipeline. Called again on
// every restart, so it holds no per-run state.
func (f *fleet) build(inst supervise.Instance, stream string) (*ship.Pipeline, error) {
	p, err := f.set.Get(inst.Provider)
	if err != nil {
		return nil, err
	}
	if err := f.verify(p, inst); err != nil {
		return nil, err
	}
	src, err := p.Source(inst.ID, stream)
	if err != nil {
		return nil, err
	}

	// The Pod's labels wholesale, which is both less code than picking the tenant keys out and a
	// closer match to what the agent writes for every other pod in the group. Nothing here has to
	// know a key: the consumer reads them from the record.
	record := ship.Record{Pod: inst.Pod, Labels: inst.Labels}

	cursor := ""
	if f.cursor != nil {
		cursor = f.cursor(inst, stream)
	}

	return ship.New(ship.Config{
		Source: src,
		Sink:   f.sink,
		Format: record.Formatter(),
		Limits: emit.Limits(0),
		Cursor: cursor,
		Log:    f.errf,
		// On because off loses the bar entirely: an un-collapsed progress bar never sends a newline,
		// so the assembler holds every frame until maxFragment and emits one 64 KiB line, which the
		// batcher then drops for exceeding the per-event cap. Collapsed, each frame replaces the last,
		// so the line stays small and arrives — as the bar's final state rather than its history.
		CollapseFrames: true,
		// No Throttled: a write to stdout has no rate to back off from. The agent owns retrying the
		// one hop that does, which is the point of shipping this way.
	}), nil
}

// reserve resolves the instance's provider and makes room for instances of them, reporting whether
// the fleet now has somewhere to put them.
func (f *fleet) reserve(name string, instances int) bool {
	p, err := f.set.Get(name)
	if err != nil {
		f.errf("no log provider for this instance", "provider", name, "err", err)
		return false
	}
	if err := p.Reserve(instances); err != nil {
		f.errf("cannot make room for this instance", "provider", name, "instances", instances, "err", err)
		return false
	}
	return true
}

// verify asks the provider whether the instance is the claim's, since the id came from an
// annotation the Pod's owner can edit. Nothing is read from an instance before it says yes.
func (f *fleet) verify(p provider.Provider, inst supervise.Instance) error {
	f.mu.Lock()
	done := f.owned[inst.Ref()]
	f.mu.Unlock()
	if done {
		return nil
	}
	ctx, cancel := context.WithTimeout(f.ctx, ownsTimeout)
	defer cancel()
	if err := p.Owns(ctx, inst.ID, inst.Claim); err != nil {
		if errors.Is(err, provider.ErrNotOwned) {
			f.errf("NOT shipping: the instance on this Pod belongs to another claim",
				"provider", inst.Provider, "instance", inst.ID, "pod", inst.Pod, "claim", inst.Claim, "err", err)
		}
		return err
	}
	f.mu.Lock()
	if f.owned == nil {
		f.owned = map[supervise.Ref]bool{}
	}
	f.owned[inst.Ref()] = true
	f.mu.Unlock()
	return nil
}
