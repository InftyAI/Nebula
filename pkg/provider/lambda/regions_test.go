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

package lambda

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/InftyAI/Nebula/pkg/provider"
)

const testEastRegion = "us-east-1"

func TestResolveRegionsUsesConfiguredGeographyAndNodePoolOrder(t *testing.T) {
	t.Setenv("LAMBDA_REGION", testEastRegion)
	t.Setenv("LAMBDA_FIREWALL_RULESET_ID", "legacy")
	t.Setenv("LAMBDA_REGIONS", `
- region: us-west-1
  geography: us
  firewallRulesetID: west
- region: europe-central-1
  geography: eu
  firewallRulesetID: eu
- region: europe-west-1
  geography: uk
  firewallRulesetID: uk
`)
	regions, err := loadLaunchRegions()
	if err != nil {
		t.Fatal(err)
	}
	p := &Provider{config: settings{regions: regions}}
	for _, tc := range []struct {
		name               string
		declared, narrowTo []string
		want               []string
	}{
		{name: "config order", want: []string{"us-west-1", "europe-central-1", "europe-west-1"}},
		{
			name:     "explicit NodePool order without duplicates",
			declared: []string{"uk", "eu", "europe-west-1", testEastRegion},
			want:     []string{"europe-west-1", "europe-central-1"},
		},
		{
			name:     "Pod narrows pool to UK",
			declared: []string{"eu", "uk"}, narrowTo: []string{"uk"}, want: []string{"europe-west-1"},
		},
		{name: "literal blocked by geography", declared: []string{"europe-west-1"}, narrowTo: []string{"eu"}},
		{name: "blank declaration is not a wildcard", declared: []string{""}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if got := p.ResolveRegions(tc.declared, tc.narrowTo); !slices.Equal(got, tc.want) {
				t.Fatalf("ResolveRegions = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestLoadLaunchRegionsLegacyAndInvalidConfig(t *testing.T) {
	t.Setenv("LAMBDA_REGION", "us-west-1")
	t.Setenv("LAMBDA_FIREWALL_RULESET_ID", "west")
	t.Setenv("LAMBDA_REGIONS", "")
	regions, err := loadLaunchRegions()
	want := []launchRegion{{Name: "us-west-1", Geography: "us", FirewallRulesetID: "west"}}
	if err != nil || !slices.Equal(regions, want) {
		t.Fatalf("legacy launch regions = %+v, %v, want %+v", regions, err, want)
	}

	valid := "{region: us-west-1, geography: us, firewallRulesetID: west}"
	for _, tc := range []struct{ name, config, message string }{
		{"empty", "[]", "at least one region"},
		{"duplicate", "[" + valid + ", " + valid + "]", "duplicate"},
		{"unknown geography", "[{region: us-west-1, geography: zz, firewallRulesetID: west}]", "geography"},
		{"missing firewall", "[{region: us-west-1, geography: us}]", "firewallRulesetID"},
		{"unknown key", "[{region: us-west-1, geography: us, firewallRulesetID: west, extra: false}]", "invalid"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("LAMBDA_REGIONS", tc.config)
			if _, err := loadLaunchRegions(); err == nil || !strings.Contains(err.Error(), tc.message) {
				t.Fatalf("loadLaunchRegions = %v, want error containing %q", err, tc.message)
			}
		})
	}
}

func TestProvisionUsesSelectedRegionForCapacityAndFirewall(t *testing.T) {
	for _, regionName := range []string{testEastRegion, "us-west-1"} {
		t.Run(regionName, func(t *testing.T) {
			launch := make(chan launchRequest, 1)
			cloud := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch r.URL.Path {
				case "/instances":
					writeInstances(t, w, nil, false)
				case "/instance-types":
					_, _ = w.Write([]byte(testInstanceTypes))
				case "/instance-operations/launch":
					var request launchRequest
					if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
						t.Error(err)
					}
					select {
					case launch <- request:
					default:
						t.Error("unexpected duplicate launch request")
					}
					_, _ = w.Write([]byte(`{"data":{"instance_ids":["vm-1"]}}`))
				default:
					t.Errorf("unexpected Lambda API call %s", r.URL.Path)
					w.WriteHeader(http.StatusBadRequest)
				}
			}))
			defer cloud.Close()
			pod, claim := workload()
			claim.Spec.Region = regionName
			p := testProvider(t, cloud, testKube(t, claim, pod))
			p.config.regions = []launchRegion{
				{Name: testEastRegion, Geography: "us", FirewallRulesetID: "east"},
				{Name: "us-west-1", Geography: "us", FirewallRulesetID: "west"},
			}

			got, err := p.Provision(context.Background(), pod, provider.ProvisionRequest{
				ClaimName: claim.Name, Region: regionName,
			})
			if regionName == testEastRegion {
				scope := p.ClassifyProvisionError(err, "A10:1", regionName)
				if !errors.Is(err, provider.ErrNoCapacity) || scope.Region != regionName || len(launch) != 0 {
					t.Fatalf("east without capacity = %+v, %v, %d launch requests", scope, err, len(launch))
				}
				return
			}
			if err != nil || got.InstanceID != "vm-1" || len(launch) != 1 {
				t.Fatalf("west provision = %+v, %v, %d launch requests", got, err, len(launch))
			}
			request := <-launch
			if request.Region != regionName || len(request.FirewallRulesets) != 1 ||
				request.FirewallRulesets[0]["id"] != "west" {
				t.Fatalf("launch used region %q and rulesets %v", request.Region, request.FirewallRulesets)
			}
		})
	}
}
