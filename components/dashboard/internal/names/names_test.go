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

package names

import (
	"strings"
	"testing"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

// TestOnlyTheDomainDiffers keeps the copies honest: renaming a key in api/v1alpha1 fails here
// rather than leaving the dashboard watching a label nothing sets.
func TestOnlyTheDomainDiffers(t *testing.T) {
	upstream := nebulav1alpha1.GroupVersion.Group
	for ours, theirs := range map[string]string{
		EnabledLabel:          nebulav1alpha1.EnabledLabel,
		ProviderSelectionGate: nebulav1alpha1.ProviderSelectionGate,
		ProviderLabel:         nebulav1alpha1.ProviderLabel,
		PoolLabel:             nebulav1alpha1.PoolLabel,
		AcceleratorTypeLabel:  nebulav1alpha1.AcceleratorTypeLabel,
		CapacityTypeLabel:     nebulav1alpha1.CapacityTypeLabel,
	} {
		if strings.TrimPrefix(ours, Domain) != strings.TrimPrefix(theirs, upstream) {
			t.Errorf("%q does not match %q apart from the domain", ours, theirs)
		}
	}
	if GroupVersion.Version != nebulav1alpha1.GroupVersion.Version {
		t.Errorf("version %s, api/v1alpha1 has %s", GroupVersion.Version, nebulav1alpha1.GroupVersion.Version)
	}
}
