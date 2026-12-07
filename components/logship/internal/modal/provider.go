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

package modal

import (
	"context"
	"fmt"

	sdk "github.com/modal-labs/modal-client/go"

	"github.com/InftyAI/Nebula/components/logship/internal/provider"
	"github.com/InftyAI/Nebula/components/logship/internal/ship"
	nebulamodal "github.com/InftyAI/Nebula/pkg/provider/modal"
)

// Provider reads Modal sandbox logs. It implements the log provider port; see internal/provider.
//
// One per process, holding the pool every sandbox's streams are spread over — which is why it is a
// long-lived object rather than something built per instance.
type Provider struct {
	pool *Pool

	// tags reads a sandbox's tags. Through the SDK rather than a Dial'd connection like the
	// streams: unary calls need the SDK's rotating auth token.
	tags  func(ctx context.Context, sandboxID string) (map[string]string, error)
	close func()
}

// Open reads the tokens from the environment and builds the pool at its smallest useful size, one
// sandbox's worth. Reserve widens it from there.
func Open() (*Provider, error) {
	creds, err := CredentialsFromEnv()
	if err != nil {
		return nil, err
	}
	pool, err := NewPool(creds, len(Descriptors))
	if err != nil {
		return nil, err
	}
	client, err := sdk.NewClientWithOptions(&sdk.ClientParams{TokenID: creds.TokenID, TokenSecret: creds.TokenSecret})
	if err != nil {
		_ = pool.Close()
		return nil, fmt.Errorf("modal client: %w", err)
	}
	tags := func(ctx context.Context, id string) (map[string]string, error) {
		sb, err := client.Sandboxes.FromID(ctx, id, nil)
		if err != nil {
			return nil, err
		}
		return sb.GetTags(ctx, nil)
	}
	return &Provider{pool: pool, tags: tags, close: client.Close}, nil
}

// Owns checks the claim tag the manager's adapter stamps on every sandbox it creates
// (nebulamodal.ClaimTagKey), the same tag it finds a claim's sandbox by.
func (p *Provider) Owns(ctx context.Context, sandboxID, claim string) error {
	tags, err := p.tags(ctx, sandboxID)
	if err != nil {
		return fmt.Errorf("reading the tags of sandbox %s: %w", sandboxID, err)
	}
	if got := tags[nebulamodal.ClaimTagKey]; got != claim {
		return fmt.Errorf("sandbox %s is tagged for claim %q, not %q: %w", sandboxID, got, claim, provider.ErrNotOwned)
	}
	return nil
}

func (p *Provider) Streams() []string { return Descriptors }

// Source picks the connection this stream keeps for its life. See Pool.Client for why it is not
// re-picked per RPC, and Source.Follow for where the slot goes back.
func (p *Provider) Source(instanceID, stream string) (ship.Source, error) {
	fd, err := ParseDescriptor(stream)
	if err != nil {
		// Before Client, so a name that maps to no descriptor cannot leak a slot.
		return nil, err
	}
	client, release := p.pool.Client()
	return Source{Client: client, Sandbox: instanceID, FD: fd, release: release}, nil
}

// Reserve widens the pool for instances sandboxes. See Pool.Grow: the ordering — before the streams
// open — is the whole contract, and growing past what is needed costs an unconnected socket.
//
// Floored at what the pool is already carrying plus this instance's own streams, because an instance
// count is not that: Supervisor.Forget drops an instance before its streams release their slots, so a
// replacement arriving while the pool sits exactly on a connection boundary would open into a pool
// sized as if the departing streams were already gone. A floor and not a lock — concurrent Ensures can
// still overshoot, which Pool.Client tolerates on purpose.
//
// The connection count rides in the error because the caller reports the failure and does not
// otherwise know the shape of what failed.
func (p *Provider) Reserve(instances int) error {
	streams := max(instances*len(Descriptors), p.pool.Live()+len(Descriptors))
	if err := p.pool.Grow(streams); err != nil {
		return fmt.Errorf("widening the pool past its %d connections: %w", p.pool.Len(), err)
	}
	return nil
}

func (p *Provider) Close() error {
	if p.close != nil {
		p.close()
	}
	return p.pool.Close()
}
