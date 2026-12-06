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

package metrics

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
)

func TestNodeClaimCollector(t *testing.T) {
	l4 := Labels{Provider: "aws", Region: "eu-north-1", CapacityType: "Spot", Accelerator: "L4", AcceleratorCount: 1}
	c := nodeClaimCollector{count: func(context.Context) ([]NodeClaimCount, error) {
		return []NodeClaimCount{
			{Labels: l4, Phase: "Allocated", N: 3},
			{Labels: Labels{Provider: "modal"}, Phase: "", N: 1},
		}, nil
	}}
	want := "# HELP nebula_nodeclaims " + nodeClaimsHelp + "\n# TYPE nebula_nodeclaims gauge\n" +
		`nebula_nodeclaims{accelerator="L4",accelerator_count="1",capacity_type="Spot",` +
		`phase="Allocated",provider="aws",region="eu-north-1"} 3` + "\n" +
		`nebula_nodeclaims{accelerator="none",accelerator_count="none",capacity_type="none",` +
		`phase="none",provider="modal",region="none"} 1` + "\n"
	if err := testutil.CollectAndCompare(c, strings.NewReader(want), "nebula_nodeclaims"); err != nil {
		t.Error(err)
	}

	// Counts whose labels render alike (an omitted region and a literal "none") are one series,
	// summed: two samples of one series would fail the whole scrape.
	alike := nodeClaimCollector{count: func(context.Context) ([]NodeClaimCount, error) {
		return []NodeClaimCount{
			{Labels: Labels{Provider: "modal"}, Phase: "Allocated", N: 2},
			{Labels: Labels{Provider: "modal", Region: "none"}, Phase: "Allocated", N: 3},
		}, nil
	}}
	merged := "# HELP nebula_nodeclaims " + nodeClaimsHelp + "\n# TYPE nebula_nodeclaims gauge\n" +
		`nebula_nodeclaims{accelerator="none",accelerator_count="none",capacity_type="none",` +
		`phase="Allocated",provider="modal",region="none"} 5` + "\n"
	if err := testutil.CollectAndCompare(alike, strings.NewReader(merged), "nebula_nodeclaims"); err != nil {
		t.Error(err)
	}

	// The GPU count is claims times accelerator count, summed across claims that render alike; a
	// CPU-only claim exports none.
	gpus := nodeClaimCollector{count: func(context.Context) ([]NodeClaimCount, error) {
		h100 := Labels{Provider: "aws", Accelerator: "H100", AcceleratorCount: 8}
		return []NodeClaimCount{
			{Labels: h100, Phase: "Allocated", N: 2},
			{
				Labels: Labels{Provider: "aws", Region: "none", Accelerator: "H100", AcceleratorCount: 8},
				Phase:  "Allocated", N: 1,
			},
			{Labels: Labels{Provider: "modal"}, Phase: "Allocated", N: 4},
		}, nil
	}}
	wantGPUs := "# HELP nebula_nodeclaim_accelerators " + nodeClaimAcceleratorsHelp +
		"\n# TYPE nebula_nodeclaim_accelerators gauge\n" +
		`nebula_nodeclaim_accelerators{accelerator="H100",accelerator_count="8",capacity_type="none",` +
		`phase="Allocated",provider="aws",region="none"} 24` + "\n"
	if err := testutil.CollectAndCompare(gpus, strings.NewReader(wantGPUs), "nebula_nodeclaim_accelerators"); err != nil {
		t.Error(err)
	}

	// A failed count is no series at all, never an error that would fail the whole scrape.
	failing := nodeClaimCollector{count: func(context.Context) ([]NodeClaimCount, error) {
		return nil, errors.New("cache not synced")
	}}
	if n := testutil.CollectAndCount(failing); n != 0 {
		t.Errorf("%d series from a failed count, want 0", n)
	}
}
