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

// Package lambda runs one GPU workload container per Lambda On-Demand Cloud VM.
package lambda

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/util/retry"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/yaml"

	nebula "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/provider/catalog"
	"github.com/InftyAI/Nebula/pkg/util"
)

const (
	statusTerminating = "terminating"
	statusTerminated  = "terminated"
)

type settings struct {
	workspace, sshKey, cluster string
	port                       int
	regions                    []launchRegion
}

type launchRegion struct {
	Name              string `json:"region"`
	Geography         string `json:"geography"`
	FirewallRulesetID string `json:"firewallRulesetID"`
}

var regionCode = regexp.MustCompile(`^[a-z]+(-[a-z0-9]+){2,}$`)

type Provider struct {
	catalog.Base
	api    *cloudClient
	reader client.Reader
	writer client.Writer
	config settings
	health func(context.Context, string) bool

	skuMu      sync.Mutex
	skus       map[string]instanceTypeEntry
	skuExpires time.Time

	// No-launch outcomes by NodeClaim UID and timestamp, until persisted.
	abandonedMu sync.Mutex
	abandoned   map[types.UID]map[time.Time]struct{}
}

var (
	_ provider.Provider      = (*Provider)(nil)
	_ provider.ClaimObserver = (*Provider)(nil)
)

func NewFromEnv(reader client.Reader, writer client.Writer) (*Provider, error) {
	config := settings{port: 8080}
	key := ""
	for _, field := range []struct {
		name string
		dest *string
	}{
		{"LAMBDA_API_KEY", &key},
		{"LAMBDA_WORKSPACE_ID", &config.workspace},
		{"LAMBDA_SSH_KEY_NAME", &config.sshKey},
		{"LAMBDA_CLUSTER_ID", &config.cluster},
	} {
		*field.dest = strings.TrimSpace(os.Getenv(field.name))
		if *field.dest == "" {
			return nil, fmt.Errorf("lambda: %s is required", field.name)
		}
	}
	if len(config.cluster) > 128 {
		return nil, errors.New("lambda: LAMBDA_CLUSTER_ID exceeds the 128-character tag limit")
	}
	regions, err := loadLaunchRegions()
	if err != nil {
		return nil, err
	}
	config.regions = regions
	if raw := os.Getenv("LAMBDA_SERVICE_PORT"); raw != "" {
		port, err := strconv.Atoi(raw)
		if err != nil || port < 1024 || port > 65535 {
			return nil, errors.New("lambda: LAMBDA_SERVICE_PORT must be between 1024 and 65535")
		}
		config.port = port
	}
	cat, err := catalog.Load()
	if err != nil {
		return nil, err
	}
	return newProvider(newCloudClient(key), reader, writer, cat, config), nil
}

func newProvider(
	api *cloudClient, reader client.Reader, writer client.Writer, cat catalog.Lookup, config settings,
) *Provider {
	probeClient := &http.Client{
		Transport: &http.Transport{DialContext: (&net.Dialer{Timeout: 2 * time.Second}).DialContext, DisableKeepAlives: true},
		Timeout:   2 * time.Second, CheckRedirect: refuseRedirect,
	}
	return &Provider{
		Base: catalog.Base{ProviderName: provider.ProviderLambda, Catalog: cat},
		api:  api, reader: reader, writer: writer, config: config,
		health: func(ctx context.Context, endpoint string) bool {
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+endpoint+"/healthz", nil)
			if err != nil {
				return false
			}
			res, err := probeClient.Do(req)
			if err != nil {
				return false
			}
			_ = res.Body.Close()
			return res.StatusCode >= 200 && res.StatusCode < 300
		},
	}
}

func (*Provider) Capabilities() provider.Capabilities {
	return provider.Capabilities{NativeTags: true, ProvisionTimeout: 60 * time.Second}
}

func loadLaunchRegions() ([]launchRegion, error) {
	raw := strings.TrimSpace(os.Getenv("LAMBDA_REGIONS"))
	if raw == "" {
		name := strings.TrimSpace(os.Getenv("LAMBDA_REGION"))
		firewall := strings.TrimSpace(os.Getenv("LAMBDA_FIREWALL_RULESET_ID"))
		if !regionCode.MatchString(name) || firewall == "" {
			return nil, errors.New(
				"lambda: set LAMBDA_REGIONS or a concrete LAMBDA_REGION with LAMBDA_FIREWALL_RULESET_ID",
			)
		}
		return []launchRegion{{Name: name, Geography: legacyGeography(name), FirewallRulesetID: firewall}}, nil
	}
	var regions []launchRegion
	if err := yaml.UnmarshalStrict([]byte(raw), &regions); err != nil {
		return nil, fmt.Errorf("lambda: invalid LAMBDA_REGIONS: %w", err)
	}
	if len(regions) == 0 {
		return nil, errors.New("lambda: LAMBDA_REGIONS must contain at least one region")
	}
	seen := make(map[string]bool, len(regions))
	for _, r := range regions {
		if !regionCode.MatchString(r.Name) || !provider.IsGeography(r.Geography) ||
			r.FirewallRulesetID == "" || strings.TrimSpace(r.FirewallRulesetID) != r.FirewallRulesetID {
			return nil, fmt.Errorf(
				"lambda: LAMBDA_REGIONS entry %q needs a region, geography and firewallRulesetID", r.Name,
			)
		}
		if seen[r.Name] {
			return nil, fmt.Errorf("lambda: duplicate LAMBDA_REGIONS entry for %q", r.Name)
		}
		seen[r.Name] = true
	}
	return regions, nil
}

// legacyGeography maps the regions in Lambda's On-Demand Cloud documentation.
// An unlisted legacy region can still be selected by its exact code.
func legacyGeography(name string) string {
	switch name {
	case "asia-northeast-1", "asia-northeast-2", "asia-south-1":
		return "ap"
	case "europe-central-1":
		return "eu"
	case "me-west-1":
		return "me"
	case "us-east-1", "us-east-2", "us-midwest-1", "us-south-1", "us-south-2", "us-south-3",
		"us-west-1", "us-west-2", "us-west-3":
		return "us"
	default:
		return ""
	}
}

func (p *Provider) ResolveRegions(declared, narrowTo []string) []string {
	tokens := declared
	if len(tokens) == 0 {
		tokens = []string{""}
	}
	var regions []string
	for _, token := range tokens {
		for _, r := range p.config.regions {
			if len(declared) != 0 && (token == "" || token != r.Name && token != r.Geography) {
				continue
			}
			if (len(narrowTo) == 0 || slices.Contains(narrowTo, r.Geography)) && !slices.Contains(regions, r.Name) {
				regions = append(regions, r.Name)
			}
		}
	}
	return regions
}

func (p *Provider) Provision(
	ctx context.Context, pod *corev1.Pod, req provider.ProvisionRequest,
) (provider.ProvisionResult, error) {
	if (req.CapacityType != "" && req.CapacityType != nebula.CapacityOnDemand) ||
		(req.Egress != nil && req.Egress.ModeOrOpen() != nebula.EgressOpen) {
		return provider.ProvisionResult{}, fmt.Errorf(
			"lambda: expected OnDemand and Open egress: %w", provider.ErrRequestRejected,
		)
	}
	if pod == nil {
		return provider.ProvisionResult{}, fmt.Errorf(
			"lambda: Pod requires a workload container: %w", provider.ErrRequestRejected,
		)
	}
	nc, err := p.provisionClaim(ctx, pod, req.ClaimName, req.Region)
	if err != nil {
		return provider.ProvisionResult{}, err
	}

	recorded, err := p.currentAttempt(ctx, nc)
	if err != nil {
		return provider.ProvisionResult{}, err
	}
	found, err := p.find(ctx, nc, recorded)
	if err != nil {
		if recorded != nil {
			err = errors.Join(errLaunchUnresolved, err)
		}
		return provider.ProvisionResult{}, err
	}
	if found != nil && found.State != provider.InstanceTerminated {
		return provider.ProvisionResult{InstanceID: found.ID, Reserved: true}, nil
	}
	if recorded != nil {
		return provider.ProvisionResult{}, launchEnded(recorded)
	}
	spec, err := p.launchRequestFromPod(ctx, pod, req, nc)
	if err != nil {
		return provider.ProvisionResult{}, err
	}

	if err := p.api.reserveLaunch(ctx); err != nil {
		return provider.ProvisionResult{}, err
	}
	a := &attempt{Started: time.Now().UTC()}
	concurrent, err := p.reserveAttempt(ctx, pod, nc, a)
	if err != nil {
		err = fmt.Errorf("lambda: reserve NodeClaim launch: %w", err)
		return provider.ProvisionResult{}, errors.Join(err, p.abandonAttempt(ctx, nc, a.Started))
	}
	if concurrent != nil {
		other, err := p.find(ctx, nc, concurrent)
		if err != nil {
			return provider.ProvisionResult{}, errors.Join(errLaunchUnresolved, err)
		}
		if other != nil && other.State != provider.InstanceTerminated {
			return provider.ProvisionResult{InstanceID: other.ID, Reserved: true}, nil
		}
		return provider.ProvisionResult{}, launchEnded(concurrent)
	}

	if err := ctx.Err(); err != nil {
		return provider.ProvisionResult{}, errors.Join(err, p.abandonAttempt(ctx, nc, a.Started))
	}
	id, err := p.api.launch(ctx, spec)
	if err != nil {
		if !definitelyRejected(err) {
			return provider.ProvisionResult{}, errors.Join(errLaunchUnresolved, err)
		}
		classified := classify(err)
		if recordErr := p.abandonAttempt(ctx, nc, a.Started); recordErr != nil {
			return provider.ProvisionResult{}, errors.Join(
				classified, fmt.Errorf("lambda: record rejected launch: %w", recordErr),
			)
		}
		return provider.ProvisionResult{}, classified
	}
	a.InstanceID = id
	if err := p.finishAttempt(ctx, nc, *a); err != nil {
		return provider.ProvisionResult{}, fmt.Errorf("lambda: record accepted launch: %w: %w", errLaunchUnresolved, err)
	}
	return provider.ProvisionResult{InstanceID: id, Reserved: true}, nil
}

func launchEnded(recorded *attempt) error {
	if recorded.Abandoned {
		return errors.New("lambda: launch attempt was abandoned before an instance was created")
	}
	return errors.New("lambda: claimed instance has already terminated")
}

// reserveAttempt retries harmless claim updates without letting two callers send a launch.
func (p *Provider) reserveAttempt(
	ctx context.Context, pod *corev1.Pod, nc *nebula.NodeClaim, a *attempt,
) (*attempt, error) {
	var concurrent *attempt
	err := retry.RetryOnConflict(retry.DefaultRetry, func() error {
		current, err := p.provisionClaim(ctx, pod, nc.Name, nc.Spec.Region)
		if err != nil {
			return err
		}
		if current.UID != nc.UID {
			return errors.New("lambda: NodeClaim changed before launch")
		}
		nc = current
		concurrent, err = readAttempt(nc)
		if err != nil || concurrent != nil {
			return err
		}
		return p.updateAttempt(ctx, nc, *a)
	})
	return concurrent, err
}

func (p *Provider) provisionClaim(
	ctx context.Context, pod *corev1.Pod, name, region string,
) (*nebula.NodeClaim, error) {
	nc, err := p.claim(ctx, name)
	if err != nil {
		return nil, err
	}
	if nc == nil || !nc.DeletionTimestamp.IsZero() || nc.Spec.Provider != p.Name() ||
		region == "" || nc.Spec.Region != region ||
		nc.Spec.PodRef.UID != string(pod.UID) || nc.Spec.PodRef.Name != pod.Name ||
		nc.Spec.PodRef.Namespace != pod.Namespace {
		return nil, fmt.Errorf("lambda: no current NodeClaim for workload: %w", provider.ErrRequestRejected)
	}
	return nc, nil
}

// Virtual-kubelet flattens Secret references into literal values before Provision.
func (p *Provider) validateSourceEnv(ctx context.Context, pod *corev1.Pod) error {
	var original corev1.Pod
	if err := p.reader.Get(ctx, client.ObjectKeyFromObject(pod), &original); err != nil {
		return fmt.Errorf("lambda: read original Pod spec: %w", err)
	}
	if original.UID != pod.UID || !original.DeletionTimestamp.IsZero() || len(original.Spec.Containers) != 1 {
		return fmt.Errorf("lambda: original workload no longer matches the Pod: %w", provider.ErrRequestRejected)
	}
	rejected := fmt.Errorf("lambda: cloud-init cannot use Secret-backed environment: %w", provider.ErrSpec)
	container := original.Spec.Containers[0]
	for _, source := range container.EnvFrom {
		if source.SecretRef != nil {
			return rejected
		}
	}
	for _, env := range container.Env {
		if env.ValueFrom != nil && env.ValueFrom.SecretKeyRef != nil {
			return rejected
		}
	}
	return nil
}

func (p *Provider) validateSKU(ctx context.Context, pod *corev1.Pod, sku, regionName string, count int32) error {
	p.skuMu.Lock()
	defer p.skuMu.Unlock()
	if time.Now().After(p.skuExpires) {
		skus, err := p.api.instanceTypes(ctx, p.config.workspace)
		if err != nil {
			return classify(err)
		}
		p.skus, p.skuExpires = skus, time.Now().Add(30*time.Second)
	}
	entry, ok := p.skus[sku]
	if !ok || entry.Type.Architecture != "x86_64" || entry.Type.Specs.GPUs != count {
		return fmt.Errorf("lambda: SKU %q does not match requested x86-64 GPU shape: %w",
			sku, provider.ErrUnsupportedAccelerator)
	}
	request, limit := util.PodResources(pod)
	if max(request.CPU, limit.CPU) > float64(entry.Type.Specs.VCPUs) ||
		max(request.MemoryMiB, limit.MemoryMiB) > entry.Type.Specs.MemoryGiB*1024 {
		return fmt.Errorf("lambda: CPU or memory exceeds the capacity of %q: %w", sku, provider.ErrSpec)
	}
	if !slices.ContainsFunc(entry.Regions, func(r region) bool { return r.Name == regionName }) {
		return fmt.Errorf("lambda: SKU %q unavailable in %s: %w", sku, regionName, provider.ErrNoCapacity)
	}
	return nil
}

func (p *Provider) Get(ctx context.Context, id, region string) (*provider.Instance, error) {
	vm, err := p.api.get(ctx, id)
	if err != nil || vm == nil {
		return nil, classify(err)
	}
	nc, err := p.claimForInstance(ctx, *vm)
	if err != nil {
		return nil, err
	}
	if !p.owns(*vm, nc) || region != "" && region != vm.Region.Name {
		return nil, nil
	}
	recorded, err := readAttempt(nc)
	if err != nil {
		return nil, err
	}
	if recorded == nil || recorded.InstanceID != id {
		// The finalizer can resolve an unrecorded launch through FindByClaim.
		return nil, nil
	}
	if !nc.DeletionTimestamp.IsZero() {
		// The finalizer uses Get to authorize terminating the recorded ID. Check
		// for duplicates now, even if the VM disappears before Terminate runs.
		return p.find(ctx, nc, recorded)
	}
	return p.observeWorkload(ctx, nc, *vm)
}

func (p *Provider) Terminate(ctx context.Context, id, region string) error {
	if id == "" {
		return nil
	}
	vm, err := p.api.get(ctx, id)
	if err != nil || vm == nil {
		return classify(err)
	}
	nc, err := p.claimForInstance(ctx, *vm)
	if err != nil {
		return err
	}
	if !p.owns(*vm, nc) || region != "" && region != vm.Region.Name {
		return errors.New("lambda: refusing to terminate an instance outside its NodeClaim")
	}
	recorded, err := readAttempt(nc)
	if err != nil {
		return err
	}
	found, err := p.find(ctx, nc, recorded)
	if err != nil {
		return err
	}
	if found == nil || found.ID != id {
		return errors.New("lambda: refusing to terminate an instance outside the launch record")
	}

	if vm.Status == statusTerminated {
		return nil
	}
	if vm.Status != statusTerminating {
		err := p.api.terminate(ctx, id)
		var apiErr *apiError
		if err != nil && (!errors.As(err, &apiErr) || apiErr.status != http.StatusNotFound) {
			return classify(err)
		}
	}
	return errors.New("lambda: waiting for instance termination to be confirmed")
}

func (p *Provider) FindByClaim(ctx context.Context, name, region string) (*provider.Instance, error) {
	nc, err := p.claim(ctx, name)
	if err != nil || nc == nil {
		return nil, err
	}
	if nc.Spec.Provider != p.Name() || nc.Spec.Region == "" || region != "" && region != nc.Spec.Region {
		return nil, errors.New("lambda: NodeClaim belongs to a different provider or region")
	}
	recorded, err := p.currentAttempt(ctx, nc)
	if err != nil {
		return nil, err
	}
	return p.find(ctx, nc, recorded)
}

func (p *Provider) find(ctx context.Context, nc *nebula.NodeClaim, recorded *attempt) (*provider.Instance, error) {
	vms, err := p.api.list(ctx, p.config.workspace)
	if err != nil {
		return nil, classify(err)
	}
	vm, recorded, err := p.lookupInstance(ctx, nc, recorded, vms, true)
	if err != nil {
		return nil, err
	}
	if vm == nil {
		if recorded != nil && !recorded.Observed && !recorded.Abandoned {
			return nil, errLaunchUnresolved
		}
		return nil, nil
	}
	out := p.observe(ctx, *vm, nc.Name, false)
	return &out, nil
}

// lookupInstance applies the same ownership and terminal-state rules for List and cleanup.
func (p *Provider) lookupInstance(
	ctx context.Context, nc *nebula.NodeClaim, recorded *attempt, candidates []instance, queryByID bool,
) (*instance, *attempt, error) {
	var vm *instance
	refreshAttempt := recorded == nil
	for i := range candidates {
		candidate := &candidates[i]
		if !p.owns(*candidate, nc) {
			continue
		}
		if refreshAttempt {
			// The VM may have appeared after this claim snapshot was read.
			current, err := p.claim(ctx, nc.Name)
			if err != nil {
				return nil, nil, fmt.Errorf("lambda: refresh NodeClaim before recording an instance: %w", err)
			}
			if !p.owns(*candidate, current) {
				return nil, nil, errors.New("lambda: NodeClaim changed while observing its instance")
			}
			recorded, err = p.currentAttempt(ctx, current)
			if err != nil {
				return nil, nil, err
			}
			nc, refreshAttempt = current, false
		}
		if candidate.Status == statusTerminated &&
			(recorded == nil || recorded.Abandoned || recorded.InstanceID != "" && recorded.InstanceID != candidate.ID) {
			continue
		}
		if vm != nil {
			return nil, nil, fmt.Errorf("lambda: multiple instances for NodeClaim %s", nc.Name)
		}
		vm = candidate
	}

	if vm == nil && queryByID && recorded != nil && recorded.InstanceID != "" {
		var err error
		vm, err = p.api.get(ctx, recorded.InstanceID)
		if err != nil {
			return nil, nil, classify(err)
		}
		if vm != nil && !p.owns(*vm, nc) {
			return nil, nil, fmt.Errorf("lambda: instance does not belong to NodeClaim %s", nc.Name)
		}
	}
	if vm != nil {
		if err := p.recordObservation(ctx, nc, recorded, vm.ID); err != nil {
			return nil, nil, err
		}
	}
	return vm, recorded, nil
}

func (p *Provider) GetByClaim(ctx context.Context, claimName string) (*provider.Instance, error) {
	nc, err := p.claim(ctx, claimName)
	if err != nil || nc == nil {
		return nil, err
	}
	if nc.Spec.Provider != p.Name() || nc.Spec.Region == "" {
		return nil, nil
	}
	recorded, err := p.currentAttempt(ctx, nc)
	if err != nil {
		return nil, err
	}
	if recorded != nil && recorded.InstanceID != "" && nc.DeletionTimestamp.IsZero() {
		vm, err := p.api.get(ctx, recorded.InstanceID)
		if err != nil {
			return nil, classify(err)
		}
		if vm != nil {
			if !p.owns(*vm, nc) {
				return nil, fmt.Errorf("lambda: instance does not belong to NodeClaim %s", nc.Name)
			}
			return p.observeClaim(ctx, nc, recorded, []instance{*vm})
		}
	}
	// A missing ID or an empty lookup still needs the workspace view to settle ownership.
	vms, err := p.api.list(ctx, p.config.workspace)
	if err != nil {
		return nil, classify(err)
	}
	return p.observeClaim(ctx, nc, recorded, vms)
}

func (p *Provider) List(ctx context.Context) ([]provider.Instance, error) {
	// Read the claims first so a concurrent launch cannot be mistaken for a missing VM.
	var claims nebula.NodeClaimList
	if err := p.reader.List(ctx, &claims, client.MatchingLabels{nebula.ProviderLabel: p.Name()}); err != nil {
		return nil, err
	}
	vms, err := p.api.list(ctx, p.config.workspace)
	if err != nil {
		return nil, classify(err)
	}
	candidates := make(map[string][]instance)
	for _, vm := range vms {
		if _, uid := scopedClaim(vm, p.config.cluster); uid != "" {
			candidates[uid] = append(candidates[uid], vm)
		}
	}

	observations := make([]*provider.Instance, len(claims.Items))
	var checks errgroup.Group
	checks.SetLimit(8)
	for i := range claims.Items {
		nc := &claims.Items[i]
		checks.Go(func() error {
			recorded, err := p.currentAttempt(ctx, nc)
			var inst *provider.Instance
			if err == nil {
				inst, err = p.observeClaim(ctx, nc, recorded, candidates[string(nc.UID)])
			}
			if err != nil {
				inst = &provider.Instance{ClaimName: nc.Name, Err: errors.Join(provider.ErrObservationUnavailable, err)}
			}
			observations[i] = inst
			return nil
		})
	}
	_ = checks.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	out := make([]provider.Instance, 0, len(observations))
	for _, inst := range observations {
		if inst != nil {
			out = append(out, *inst)
		}
	}
	return out, nil
}

func (p *Provider) observeClaim(
	ctx context.Context, nc *nebula.NodeClaim, recorded *attempt, candidates []instance,
) (*provider.Instance, error) {
	vm, recorded, err := p.lookupInstance(ctx, nc, recorded, candidates, nc.DeletionTimestamp.IsZero())
	if err != nil {
		return nil, err
	}
	if vm == nil {
		if recorded == nil || !nc.DeletionTimestamp.IsZero() {
			return nil, nil
		}
		if recorded.Abandoned {
			return &provider.Instance{ClaimName: nc.Name, State: provider.InstanceFailed}, nil
		}
		if recorded.InstanceID == "" {
			return nil, errLaunchUnresolved
		}
		state := provider.InstancePending
		if recorded.Observed {
			// A confirmed absence must settle an unresolved launch even if the
			// virtual kubelet started tracking it after we first observed the VM.
			state = provider.InstanceTerminated
		}
		return &provider.Instance{
			ID: recorded.InstanceID, ClaimName: nc.Name, Region: nc.Spec.Region,
			CapacityType: nebula.CapacityOnDemand, State: state,
		}, nil
	}
	return p.observeWorkload(ctx, nc, *vm)
}

func (p *Provider) observeWorkload(ctx context.Context, nc *nebula.NodeClaim, vm instance) (*provider.Instance, error) {
	inst := p.observe(ctx, vm, nc.Name, true)
	if inst.State == provider.InstanceNotReady {
		wasRunning, err := p.workloadWasRunning(ctx, nc)
		if err != nil {
			return nil, err
		}
		if !wasRunning {
			inst.State = provider.InstancePending
		}
	}
	return &inst, nil
}

func (p *Provider) recordObservation(ctx context.Context, nc *nebula.NodeClaim, record *attempt, id string) error {
	if record == nil {
		return nil
	}
	if record.InstanceID != "" && record.InstanceID != id {
		return fmt.Errorf("lambda: instance does not match the launch record for NodeClaim %s", nc.Name)
	}
	if record.Observed {
		return nil
	}
	observed := attempt{Started: record.Started, InstanceID: id, Observed: true}
	if err := p.finishAttempt(ctx, nc, observed); err != nil {
		return fmt.Errorf("lambda: record observed launch: %w", err)
	}
	return nil
}

// The Pod carries its previous phase across manager restarts and probe failures.
func (p *Provider) workloadWasRunning(ctx context.Context, nc *nebula.NodeClaim) (bool, error) {
	ref := nc.Spec.PodRef
	var pod corev1.Pod
	err := p.reader.Get(ctx, client.ObjectKey{Namespace: ref.Namespace, Name: ref.Name}, &pod)
	if apierrors.IsNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	return string(pod.UID) == ref.UID && pod.Status.Phase == corev1.PodRunning, nil
}

func (p *Provider) observe(ctx context.Context, vm instance, name string, probe bool) provider.Instance {
	result := provider.Instance{ID: vm.ID, ClaimName: name, Region: vm.Region.Name,
		CapacityType: nebula.CapacityOnDemand, State: provider.InstancePending}
	switch vm.Status {
	case "active":
		result.State = provider.InstanceNotReady
		// The public address comes from the owned VM record, while the port and path are operator-controlled.
		ip, err := netip.ParseAddr(vm.IP)
		if probe && err == nil && ip.Is4() && ip.IsGlobalUnicast() && !ip.IsPrivate() {
			endpoint := net.JoinHostPort(ip.String(), strconv.Itoa(p.config.port))
			if p.health(ctx, endpoint) {
				result.State, result.Endpoint = provider.InstanceRunning, endpoint
			}
		}
	case "unhealthy", statusTerminating:
		result.State = provider.InstanceNotReady
	case statusTerminated, "preempted":
		result.State = provider.InstanceTerminated
	}
	return result
}

func (*Provider) ClassifyProvisionError(err error, accelerator, region string) provider.BlockScope {
	block := provider.ClassifyError(err, nebula.CapacityOnDemand, accelerator)
	if block.Deny == provider.DenyCandidate || block.Deny == provider.DenyWorkload {
		block.Region = region
	}
	return block
}

func classify(err error) error {
	var apiErr *apiError
	if !errors.As(err, &apiErr) || apiErr.status >= 500 {
		return err
	}
	var category error
	switch apiErr.code {
	case codeInvalidAPIKey, codeAccountInactive, codeForbidden:
		category = provider.ErrAuth
	case codeInsufficientCapacity:
		category = provider.ErrNoCapacity
	case codeQuotaExceeded:
		category = provider.ErrQuota
	case codeInvalidParameters, codeInvalidAddress, codeObjectMissing:
		category = provider.ErrRequestRejected
	default:
		return err
	}
	return fmt.Errorf("%w: %w", category, err)
}
