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
	"errors"
	"testing"

	"github.com/InftyAI/Nebula/components/logship/internal/provider"
	nebulamodal "github.com/InftyAI/Nebula/pkg/provider/modal"
)

func TestOwnsReadsTheClaimTag(t *testing.T) {
	outage := errors.New("unavailable")
	for name, tc := range map[string]struct {
		tags    map[string]string
		err     error
		wantErr error
	}{
		"tagged for this claim":   {tags: map[string]string{nebulamodal.ClaimTagKey: "ns-p"}},
		"tagged for another":      {tags: map[string]string{nebulamodal.ClaimTagKey: "other-p"}, wantErr: provider.ErrNotOwned},
		"not one of ours at all":  {tags: map[string]string{}, wantErr: provider.ErrNotOwned},
		"modal could not be read": {err: outage, wantErr: outage},
	} {
		t.Run(name, func(t *testing.T) {
			p := &Provider{tags: func(context.Context, string) (map[string]string, error) { return tc.tags, tc.err }}
			err := p.Owns(context.Background(), "sb-1", "ns-p")
			if !errors.Is(err, tc.wantErr) || (tc.wantErr == nil) != (err == nil) {
				t.Fatalf("Owns = %v, want %v", err, tc.wantErr)
			}
			if errors.Is(err, outage) && errors.Is(err, provider.ErrNotOwned) {
				t.Fatal("an outage must not read as a foreign instance")
			}
		})
	}
}
