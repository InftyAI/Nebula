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

// Package names is the one place the dashboard spells Nebula's API group and well-known keys.
// Domain is api/v1alpha1's; a build of Nebula under another API group changes it here, and
// config/rbac.yaml's apiGroups with it, and the dashboard reads that cluster (names_test.go holds
// every key to api/v1alpha1 apart from the domain).
package names

import (
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
)

const Domain = "nebula.inftyai.com"

var GroupVersion = schema.GroupVersion{Group: Domain, Version: nebulav1alpha1.GroupVersion.Version}

const (
	EnabledLabel          = Domain + "/enabled"
	ProviderSelectionGate = Domain + "/provider-selection"
	ProviderLabel         = Domain + "/provider"
	PoolLabel             = Domain + "/nodepool"
	AcceleratorTypeLabel  = Domain + "/accelerator-type"
	CapacityTypeLabel     = Domain + "/capacity-type"
)

// AddToScheme registers api/v1alpha1's types under GroupVersion. It replaces, never joins,
// nebulav1alpha1.AddToScheme: a type known under two groups makes every List ambiguous.
func AddToScheme(s *runtime.Scheme) error {
	s.AddKnownTypes(GroupVersion,
		&nebulav1alpha1.NodeClaim{}, &nebulav1alpha1.NodeClaimList{},
		&nebulav1alpha1.NodePool{}, &nebulav1alpha1.NodePoolList{})
	metav1.AddToGroupVersion(s, GroupVersion)
	return nil
}
