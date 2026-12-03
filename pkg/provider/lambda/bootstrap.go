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
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strconv"
	"strings"

	corev1 "k8s.io/api/core/v1"

	nebula "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

func (p *Provider) launchRequestFromPod(
	ctx context.Context, pod *corev1.Pod, req provider.ProvisionRequest, nc *nebula.NodeClaim,
) (launchRequest, error) {
	if err := validateWorkload(pod, req, p.config.port); err != nil {
		return launchRequest{}, err
	}
	regionIndex := slices.IndexFunc(p.config.regions, func(r launchRegion) bool { return r.Name == req.Region })
	if regionIndex < 0 {
		return launchRequest{}, fmt.Errorf("lambda: region %q is not configured: %w",
			req.Region, provider.ErrRequestRejected)
	}
	if err := p.validateSourceEnv(ctx, pod); err != nil {
		return launchRequest{}, err
	}
	script, err := renderBootstrap(pod, req.Env.Config, p.config.port)
	if err != nil {
		return launchRequest{}, err
	}
	accel, count, err := util.AcceleratorRequest(pod)
	if err != nil {
		return launchRequest{}, fmt.Errorf("lambda: %w: %w", provider.ErrRequestRejected, err)
	}
	ids, ok := p.MapAccelerator(accel, count)
	if !ok {
		return launchRequest{}, fmt.Errorf("lambda: %w", provider.ErrUnsupportedAccelerator)
	}
	sku := ids[0]
	if err := p.validateSKU(ctx, pod, sku, req.Region, count); err != nil {
		return launchRequest{}, err
	}

	return launchRequest{
		Region: req.Region, InstanceType: sku, Name: instanceName(nc), UserData: script,
		Workspace: p.config.workspace, SSHKeyNames: []string{p.config.sshKey},
		Image: map[string]string{"family": "lambda-stack-24-04"}, Tags: claimTags(p.config.cluster, nc),
		FirewallRulesets: []map[string]string{{"id": p.config.regions[regionIndex].FirewallRulesetID}},
	}, nil
}

func renderBootstrap(pod *corev1.Pod, env map[string]string, port int) (string, error) {
	c := pod.Spec.Containers[0]

	var script strings.Builder
	script.WriteString("#!/bin/bash\nset -euo pipefail\n")
	fmt.Fprintf(&script, "docker pull -- %s\n", util.ShellQuote(c.Image))
	script.WriteString("docker run --detach --name nebula-workload --restart always --pull never --gpus all")
	fmt.Fprintf(&script, " --publish %d:%d", port, port)
	_, limits := util.PodResources(pod)
	if limits.CPU > 0 {
		fmt.Fprintf(&script, " --cpus %s", strconv.FormatFloat(limits.CPU, 'f', -1, 64))
	}
	if limits.MemoryMiB > 0 {
		fmt.Fprintf(&script, " --memory %dm", limits.MemoryMiB)
	}
	if c.WorkingDir != "" {
		fmt.Fprintf(&script, " --workdir %s", util.ShellQuote(c.WorkingDir))
	}
	for _, k := range slices.Sorted(maps.Keys(env)) {
		fmt.Fprintf(&script, " --env %s", util.ShellQuote(k+"="+env[k]))
	}
	if len(c.Command) > 0 {
		fmt.Fprintf(&script, " --entrypoint %s", util.ShellQuote(c.Command[0]))
	}
	fmt.Fprintf(&script, " -- %s", util.ShellQuote(c.Image))
	if len(c.Command) > 1 {
		for _, arg := range c.Command[1:] {
			fmt.Fprintf(&script, " %s", util.ShellQuote(arg))
		}
	}
	for _, arg := range c.Args {
		fmt.Fprintf(&script, " %s", util.ShellQuote(arg))
	}
	script.WriteByte('\n')
	if script.Len() > 1_000_000 {
		return "", fmt.Errorf("lambda: cloud-init exceeds 1 MB: %w", provider.ErrSpec)
	}
	return script.String(), nil
}

func validateWorkload(pod *corev1.Pod, req provider.ProvisionRequest, port int) error {
	if req.RegistryAuth != nil {
		return fmt.Errorf("%w: %w", provider.ErrSpec, req.RegistryAuth.Unsupported("lambda"))
	}
	if len(req.Env.Secrets) != 0 {
		return fmt.Errorf("lambda: cloud-init requires a non-secret environment: %w", provider.ErrSpec)
	}
	if pod == nil {
		return fmt.Errorf("lambda: Pod requires a workload container: %w", provider.ErrRequestRejected)
	}
	if err := util.ValidateExternalPodShape(&pod.Spec); err != nil {
		return fmt.Errorf("lambda: %w: %w", err, provider.ErrSpec)
	}
	if len(pod.Spec.EphemeralContainers)+len(pod.Spec.Volumes) != 0 ||
		pod.Spec.HostPID || pod.Spec.HostIPC ||
		pod.Spec.SecurityContext != nil && !reflect.DeepEqual(*pod.Spec.SecurityContext, corev1.PodSecurityContext{}) {
		return fmt.Errorf("lambda: expected a workload without volumes, ephemeral containers or host namespaces: %w",
			provider.ErrSpec)
	}
	if pod.Spec.RestartPolicy != "" && pod.Spec.RestartPolicy != corev1.RestartPolicyAlways {
		return fmt.Errorf("lambda: only restartPolicy Always is supported: %w", provider.ErrSpec)
	}
	return validateContainer(pod.Spec.Containers[0], port)
}

func validateContainer(c corev1.Container, port int) error {
	if c.Image == "" {
		return fmt.Errorf("lambda: Pod requires a container image: %w", provider.ErrRequestRejected)
	}
	if c.SecurityContext != nil || c.LivenessProbe != nil || c.StartupProbe != nil ||
		c.Lifecycle != nil || c.Stdin || c.TTY {
		return fmt.Errorf("lambda: unsupported security context or process settings: %w",
			provider.ErrSpec)
	}
	for _, resources := range []corev1.ResourceList{c.Resources.Requests, c.Resources.Limits} {
		for name := range resources {
			switch name {
			case corev1.ResourceCPU, corev1.ResourceMemory, "nvidia.com/gpu":
			default:
				return fmt.Errorf("lambda: unsupported resource %s: %w", name, provider.ErrSpec)
			}
		}
	}
	if len(c.Ports) != 1 || c.Ports[0].ContainerPort != int32(port) || c.Ports[0].HostPort != 0 ||
		c.Ports[0].HostIP != "" || c.Ports[0].Protocol != "" && c.Ports[0].Protocol != corev1.ProtocolTCP {
		return fmt.Errorf("lambda: declare container TCP port %d: %w", port, provider.ErrSpec)
	}
	if c.ReadinessProbe != nil {
		return fmt.Errorf("lambda: the provider probes /healthz on port %d: %w", port, provider.ErrSpec)
	}

	return nil
}
