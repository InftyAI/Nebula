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

package podenv

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

// ClientResources must report a missing object as NotFound, which is how an optional reference
// is told apart from a failed read.
func TestClientResources(t *testing.T) {
	cm := FakeConfigMap("ns", "cm", map[string]string{"K": "v"})
	secret := FakeSecret("ns", "s", map[string]string{"K": "v"})
	svc := FakeService("ns", "svc", "10.0.0.1", "TCP", 80)
	r := ClientResources(fake.NewClientBuilder().WithObjects(cm, secret, svc).Build())
	ctx := context.Background()

	if got, err := r.GetConfigMap(ctx, "cm", "ns"); err != nil || got.Data["K"] != "v" {
		t.Fatalf("GetConfigMap = %v, %v", got, err)
	}
	if got, err := r.GetSecret(ctx, "s", "ns"); err != nil || string(got.Data["K"]) != "v" {
		t.Fatalf("GetSecret = %v, %v", got, err)
	}
	if got, err := r.ListServices(ctx); err != nil || len(got) != 1 || got[0].Name != "svc" {
		t.Fatalf("ListServices = %v, %v", got, err)
	}
	if _, err := r.GetConfigMap(ctx, "absent", "ns"); !apierrors.IsNotFound(err) {
		t.Fatalf("absent configmap: %v, want NotFound", err)
	}
	if _, err := r.GetSecret(ctx, "absent", "ns"); !apierrors.IsNotFound(err) {
		t.Fatalf("absent secret: %v, want NotFound", err)
	}
}

// Pinned because the design assumed otherwise: virtual-kubelet refuses status.* fieldRefs, so
// such a Pod fails today too, and the copy keeps that.
func TestStatusFieldRefsAreRefused(t *testing.T) {
	for _, path := range []string{"status.hostIP", "status.podIP"} {
		pod := &corev1.Pod{Spec: corev1.PodSpec{Containers: []corev1.Container{{Env: []corev1.EnvVar{{
			Name:      "X",
			ValueFrom: &corev1.EnvVarSource{FieldRef: &corev1.ObjectFieldSelector{APIVersion: "v1", FieldPath: path}},
		}}}}}}
		err := PopulateEnvironmentVariables(context.Background(), pod, FakeResourceManager(), FakeEventRecorder(1))
		if err == nil || !strings.Contains(err.Error(), "unsupported fieldPath") {
			t.Errorf("%s: err = %v, want unsupported fieldPath", path, err)
		}
	}
}
