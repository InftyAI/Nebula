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

// Package view turns the cluster's Nebula objects into what the dashboard shows. It is pure: Build
// takes lists and a clock, so every number on the page is testable without an API server.
package view

import (
	"sort"
	"strconv"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/components/dashboard/internal/names"
	"github.com/InftyAI/Nebula/pkg/provider"
)

// CostSourceOpenCost marks a claim priced by OpenCost rather than by Nebula's catalog.
const CostSourceOpenCost = "opencost"

// Auth states for a provider. Unknown is what every provider reads without Prometheus: the
// credential state lives only in the manager's nebula_provider_auth_failing gauge.
const (
	AuthOK      = "ok"
	AuthFailing = "failing"
	AuthUnknown = "unknown"
)

// Inputs is everything Build reads. Offerings is keyed by provider name; Auth by provider name,
// absent meaning AuthUnknown.
type Inputs struct {
	Claims    []nebulav1alpha1.NodeClaim
	Pools     []nebulav1alpha1.NodePool
	Pods      []corev1.Pod
	Nodes     []corev1.Node
	Clusters  []Cluster
	Offerings map[string][]provider.Offering
	Auth      map[string]string
	// ExternalCost is the current hourly rate of a claim Nebula does not price (see costTracked),
	// from another source, today OpenCost, keyed by the claim's cluster and its real Pod. Nil means
	// there is none.
	ExternalCost func(cluster, namespace, pod string) (usdPerHour float64, ok bool)
}

type Snapshot struct {
	GeneratedAt time.Time    `json:"generatedAt"`
	Overview    Overview     `json:"overview"`
	Instances   []Instance   `json:"instances"`
	Pools       []Pool       `json:"pools"`
	Providers   []Provider   `json:"providers"`
	Clusters    []Cluster    `json:"clusters"`
	Waiting     []WaitingPod `json:"waiting"`
}

// Overview's burn rate is the list price of every claim that accrues right now (Running, see
// NodeClaimPhase), so it is live where the Prometheus burn rate is a 30m average.
type Overview struct {
	Instances      int            `json:"instances"`
	ByStatus       map[string]int `json:"byStatus"`
	BurnUSDPerHour float64        `json:"burnUSDPerHour"`
	// EstimatedUSD is the lifetime EST_COST of the live claims only. Final claims are left
	// out because deleting their Pod deletes them, which would make a cumulative total fall.
	EstimatedUSD float64 `json:"estimatedUSD"`
	Unpriced     int     `json:"unpriced"`
	Untracked    int     `json:"untracked"`
	// OpenCostUSDPerHour is the part of BurnUSDPerHour that is OpenCost's estimate, not list price.
	OpenCostUSDPerHour float64     `json:"openCostUSDPerHour"`
	Waiting            int         `json:"waiting"`
	Providers          int         `json:"providers"`
	ProvidersReady     int         `json:"providersReady"`
	Pools              int         `json:"pools"`
	PoolsReady         int         `json:"poolsReady"`
	ByProvider         []Breakdown `json:"byProvider"`
	ByAccelerator      []Breakdown `json:"byAccelerator"`
}

// Every BurnUSDPerHour below leaves out two kinds of accruing claim, counted apart so a row that
// reads $0 says why: Unpriced ones, which a catalog row would fix, and Untracked ones, whose
// provider reports no cost by design (see costTracked).
type Breakdown struct {
	Key            string  `json:"key"`
	Instances      int     `json:"instances"`
	BurnUSDPerHour float64 `json:"burnUSDPerHour"`
	Unpriced       int     `json:"unpriced"`
	Untracked      int     `json:"untracked"`
}

type Instance struct {
	Name         string `json:"name"`
	Namespace    string `json:"namespace"`
	Pod          string `json:"pod"`
	Provider     string `json:"provider"`
	Region       string `json:"region"`
	CapacityType string `json:"capacityType"`
	Accelerator  string `json:"accelerator"`
	Pool         string `json:"pool"`
	Status       string `json:"status"`
	InstanceID   string `json:"instanceID"`
	// PriceUSDPerHour is nil for a claim with no usable price, never 0: see the Cost section of
	// docs/metrics.md for why an unpriced claim must not sum as free.
	PriceUSDPerHour *float64 `json:"priceUSDPerHour"`
	// CostTracked is false where no source prices the claim: the provider reports no cost and no
	// external source has it either, so a nil price is expected rather than a catalog gap.
	CostTracked bool `json:"costTracked"`
	// CostSource says whose numbers the price and accrued cost are: "catalog" (Nebula's list price)
	// or CostSourceOpenCost (OpenCost's estimate for the real Pod). The two are never mixed in one claim.
	CostSource       string            `json:"costSource,omitempty"`
	EstimatedCostUSD float64           `json:"estimatedCostUSD"`
	Created          time.Time         `json:"created"`
	AllocatedAt      *time.Time        `json:"allocatedAt,omitempty"`
	CostLabels       map[string]string `json:"costLabels,omitempty"`
}

type Pool struct {
	Name          string           `json:"name"`
	Providers     []PoolProvider   `json:"providers"`
	CapacityTypes []string         `json:"capacityTypes"`
	Strategy      string           `json:"strategy"`
	Ready         string           `json:"ready"`
	ReadyReason   string           `json:"readyReason"`
	ReadyMessage  string           `json:"readyMessage"`
	Placed        map[string]int32 `json:"placed"`
	Instances     int              `json:"instances"`
	// Waiting counts the pool's Pods still at the gate: with Instances, how much of the pool is
	// placed.
	Waiting int `json:"waiting"`
	// Allocated counts the pool's instances that are up; Instances also holds those still being
	// provisioned. Allocated out of Instances plus Waiting is how much of the pool is running.
	Allocated      int     `json:"allocated"`
	BurnUSDPerHour float64 `json:"burnUSDPerHour"`
	Unpriced       int     `json:"unpriced"`
	Untracked      int     `json:"untracked"`
}

type PoolProvider struct {
	Name    string   `json:"name"`
	Weight  *int32   `json:"weight,omitempty"`
	Regions []string `json:"regions,omitempty"`
}

// Provider merges three sources that can disagree, on purpose: a provider a pool names but whose
// virtual node is missing is exactly the misconfiguration worth showing (Registered false).
type Provider struct {
	Name           string         `json:"name"`
	Registered     bool           `json:"registered"`
	NodeName       string         `json:"nodeName"`
	NodeReady      bool           `json:"nodeReady"`
	Auth           string         `json:"auth"`
	Pools          []string       `json:"pools"`
	Instances      int            `json:"instances"`
	ByStatus       map[string]int `json:"byStatus"`
	BurnUSDPerHour float64        `json:"burnUSDPerHour"`
	Unpriced       int            `json:"unpriced"`
	Untracked      int            `json:"untracked"`
	Offerings      []Offering     `json:"offerings"`
}

type Offering struct {
	Accelerator   string  `json:"accelerator"`
	AcceleratorID string  `json:"acceleratorID"`
	GPUCount      int     `json:"gpuCount"`
	CapacityType  string  `json:"capacityType"`
	Region        string  `json:"region"`
	PricePerHour  float64 `json:"pricePerHour"`
	Available     bool    `json:"available"`
}

// Cluster is one row of the kubernetes provider's cluster table. Its claims are matched by region,
// which is the cluster's identity on a NodeClaim (see ClusterConfig.Region), Terminated ones too.
// It carries no cost:
// the kubernetes provider reports none (see costTracked).
type Cluster struct {
	Name           string `json:"name"`
	Provider       string `json:"provider"`
	Region         string `json:"region"`
	Geography      string `json:"geography"`
	NodeAutoscaler string `json:"nodeAutoscaler,omitempty"`
	Instances      int    `json:"instances"`
}

type WaitingPod struct {
	Namespace   string    `json:"namespace"`
	Name        string    `json:"name"`
	Pool        string    `json:"pool"`
	Accelerator string    `json:"accelerator"`
	Created     time.Time `json:"created"`
}

// live is a claim still holding, or about to hold, an instance. Final claims are history: shown
// in the table, never counted as instances.
func live(c *nebulav1alpha1.NodeClaim) bool {
	return !c.Status.Finished()
}

func accrues(c *nebulav1alpha1.NodeClaim) bool {
	return c.Status.CurrentPhase() == nebulav1alpha1.NodeClaimRunning
}

// status is the claim's state in the words of kubectl's STATUS column: its reason while live, its
// phase once final, since a Failed claim's reason is its Pod's and unbounded. A claim the manager
// has not rewritten yet carries no reason, so one is derived from its old phase.
func status(c *nebulav1alpha1.NodeClaim) string {
	switch st := &c.Status; {
	case st.Finished():
		return string(st.CurrentPhase())
	case st.Reason != "":
		return st.Reason
	case st.Phase == nebulav1alpha1.NodeClaimTerminatingDeprecated:
		return nebulav1alpha1.NodeClaimReasonTerminating
	case st.CurrentPhase() == nebulav1alpha1.NodeClaimRunning:
		return nebulav1alpha1.NodeClaimReasonAllocated
	}
	return nebulav1alpha1.NodeClaimReasonProvisioning
}

// current fills AllocatedAt from ProvisionedAt on a claim written before that rename, for a
// dashboard rolled out ahead of the manager that migrates it. Remove with the deprecated phases.
func current(c *nebulav1alpha1.NodeClaim) *nebulav1alpha1.NodeClaim {
	if c.Status.AllocatedAt != nil || c.Status.ProvisionedAt == nil {
		return c
	}
	c = c.DeepCopy()
	c.Status.AllocatedAt = c.Status.ProvisionedAt
	return c
}

func Build(now time.Time, in Inputs) Snapshot {
	s := Snapshot{
		GeneratedAt: now,
		Overview:    Overview{ByStatus: map[string]int{}},
		Instances:   []Instance{},
		Pools:       []Pool{},
		Providers:   []Provider{},
		Clusters:    []Cluster{},
		Waiting:     []WaitingPod{},
	}
	providers := map[string]*Provider{}
	prov := func(name string) *Provider {
		p, ok := providers[name]
		if !ok {
			p = &Provider{Name: name, Auth: AuthUnknown, ByStatus: map[string]int{}, Pools: []string{}, Offerings: []Offering{}}
			providers[name] = p
		}
		return p
	}
	byProvider, byAccel := map[string]*Breakdown{}, map[string]*Breakdown{}
	byPool := map[string]*Breakdown{}
	allocatedIn := map[string]int{}
	inRegion := map[string]int{}

	// The kubernetes provider's claims carry their cluster's region, not its name (see Cluster).
	clusterIn := map[string]string{}
	for _, cl := range in.Clusters {
		clusterIn[cl.Region] = cl.Name
	}

	for i := range in.Claims {
		c := current(&in.Claims[i])
		inst := instance(c)
		priceExternally(&inst, c, in.ExternalCost, clusterIn, now)
		s.Instances = append(s.Instances, inst)
		// A cluster counts every claim it holds, final ones included: the claim exists until its Pod
		// is deleted, so it is still that cluster's to explain.
		if c.Spec.Provider == provider.ProviderKubernetes {
			inRegion[c.Spec.Region]++
		}
		if !live(c) {
			continue
		}
		s.Overview.EstimatedUSD += inst.EstimatedCostUSD
		var ch charge
		if accrues(c) {
			switch {
			case !inst.CostTracked:
				ch.untracked = 1
			case inst.PriceUSDPerHour == nil:
				ch.unpriced = 1
			default:
				ch.burn = *inst.PriceUSDPerHour
				if inst.CostSource == CostSourceOpenCost {
					s.Overview.OpenCostUSDPerHour += ch.burn
				}
			}
		}
		s.Overview.Unpriced += ch.unpriced
		s.Overview.Untracked += ch.untracked
		status := inst.Status
		s.Overview.Instances++
		s.Overview.ByStatus[status]++
		s.Overview.BurnUSDPerHour += ch.burn
		p := prov(inst.Provider)
		p.Instances++
		p.ByStatus[status]++
		p.BurnUSDPerHour += ch.burn
		p.Unpriced += ch.unpriced
		p.Untracked += ch.untracked
		add(byProvider, inst.Provider, ch)
		add(byAccel, inst.Accelerator, ch)
		add(byPool, c.Spec.PoolRef, ch)
		if accrues(c) {
			allocatedIn[c.Spec.PoolRef]++
		}

	}
	sort.Slice(s.Instances, func(i, j int) bool { return s.Instances[i].Created.After(s.Instances[j].Created) })
	s.Overview.ByProvider = sorted(byProvider)
	s.Overview.ByAccelerator = sorted(byAccel)

	for i := range in.Pools {
		np := &in.Pools[i]
		pool := Pool{
			Name:          np.Name,
			Providers:     []PoolProvider{},
			CapacityTypes: []string{},
			Strategy:      string(np.Spec.Strategy),
			Ready:         string(metav1.ConditionUnknown),
			Placed:        np.Status.Placed,
		}
		if b := byPool[np.Name]; b != nil {
			pool.Instances, pool.BurnUSDPerHour, pool.Unpriced, pool.Untracked = b.Instances, b.BurnUSDPerHour, b.Unpriced, b.Untracked
			pool.Allocated = allocatedIn[np.Name]
		}
		for _, ps := range np.Spec.Providers {
			pool.Providers = append(pool.Providers, PoolProvider{Name: ps.Name, Weight: ps.Weight, Regions: ps.Regions})
			p := prov(ps.Name)
			p.Pools = append(p.Pools, np.Name)
		}
		for _, ct := range np.Spec.CapacityTypes {
			pool.CapacityTypes = append(pool.CapacityTypes, string(ct))
		}
		if cond := meta.FindStatusCondition(np.Status.Conditions, nebulav1alpha1.NodePoolConditionReady); cond != nil {
			pool.Ready, pool.ReadyReason, pool.ReadyMessage = string(cond.Status), cond.Reason, cond.Message
		}
		if pool.Ready == string(metav1.ConditionTrue) {
			s.Overview.PoolsReady++
		}
		s.Pools = append(s.Pools, pool)
	}
	sort.Slice(s.Pools, func(i, j int) bool { return s.Pools[i].Name < s.Pools[j].Name })
	s.Overview.Pools = len(s.Pools)

	for i := range in.Nodes {
		n := &in.Nodes[i]
		name := n.Labels[names.ProviderLabel]
		if name == "" {
			continue
		}
		p := prov(name)
		p.Registered, p.NodeName, p.NodeReady = true, n.Name, nodeReady(n)
	}
	for name, p := range providers {
		if a, ok := in.Auth[name]; ok {
			p.Auth = a
		}
		for _, o := range in.Offerings[name] {
			p.Offerings = append(p.Offerings, Offering{
				Accelerator:   o.AcceleratorType,
				AcceleratorID: o.AcceleratorID,
				GPUCount:      int(o.GPUCount),
				CapacityType:  string(o.CapacityType),
				Region:        o.Region,
				PricePerHour:  o.PricePerHour,
				Available:     o.Available,
			})
		}
		sort.Strings(p.Pools)
		s.Providers = append(s.Providers, *p)
		if p.Registered && p.NodeReady {
			s.Overview.ProvidersReady++
		}
	}
	sort.Slice(s.Providers, func(i, j int) bool { return s.Providers[i].Name < s.Providers[j].Name })
	s.Overview.Providers = len(s.Providers)

	for _, c := range in.Clusters {
		c.Instances = inRegion[c.Region]
		s.Clusters = append(s.Clusters, c)
	}

	for i := range in.Pods {
		pod := &in.Pods[i]
		if !gated(pod) {
			continue
		}
		s.Waiting = append(s.Waiting, WaitingPod{
			Namespace:   pod.Namespace,
			Name:        pod.Name,
			Pool:        pod.Labels[names.PoolLabel],
			Accelerator: pod.Labels[names.AcceleratorTypeLabel],
			Created:     pod.CreationTimestamp.Time,
		})
	}
	sort.Slice(s.Waiting, func(i, j int) bool { return s.Waiting[i].Created.Before(s.Waiting[j].Created) })
	countWaitingPerPool(s.Pools, s.Waiting)
	s.Overview.Waiting = len(s.Waiting)
	return s
}

func instance(c *nebulav1alpha1.NodeClaim) Instance {
	inst := Instance{
		Name:         c.Name,
		Namespace:    c.Spec.PodRef.Namespace,
		Pod:          c.Spec.PodRef.Name,
		Provider:     c.Spec.Provider,
		Region:       c.Spec.Region,
		CapacityType: string(c.Spec.CapacityType),
		Accelerator:  c.Spec.Accelerator,
		Pool:         c.Spec.PoolRef,
		Status:       status(c),
		InstanceID:   c.Status.InstanceID,
		CostTracked:  costTracked(c.Spec.Provider),
		Created:      c.CreationTimestamp.Time,
		CostLabels:   c.Status.CostLabels,
	}
	if v, err := strconv.ParseFloat(c.Status.PriceUSDPerHour, 64); err == nil {
		inst.PriceUSDPerHour = &v
		inst.CostSource = "catalog"
	}
	if v, err := strconv.ParseFloat(c.Status.EstimatedCostUSD, 64); err == nil {
		inst.EstimatedCostUSD = v
	}
	if c.Status.AllocatedAt != nil {
		t := c.Status.AllocatedAt.Time
		inst.AllocatedAt = &t
	}
	return inst
}

// charge is what one accruing claim adds to a total: its price, or a count of why it has none.
type charge struct {
	burn                float64
	unpriced, untracked int
}

// costTracked reports whether a provider prices its instances at all. The kubernetes provider does
// not, on purpose: a pod on a shared node has no price of its own, and OpenCost covers those
// clusters (see its package doc). A nil price there is the design, not a catalog gap.
func costTracked(providerName string) bool {
	return providerName != provider.ProviderKubernetes
}

func add(m map[string]*Breakdown, key string, ch charge) {
	if key == "" {
		key = "none"
	}
	b, ok := m[key]
	if !ok {
		b = &Breakdown{Key: key}
		m[key] = b
	}
	b.Instances++
	b.BurnUSDPerHour += ch.burn
	b.Unpriced += ch.unpriced
	b.Untracked += ch.untracked
}

func sorted(m map[string]*Breakdown) []Breakdown {
	out := make([]Breakdown, 0, len(m))
	for _, b := range m {
		out = append(out, *b)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].BurnUSDPerHour != out[j].BurnUSDPerHour {
			return out[i].BurnUSDPerHour > out[j].BurnUSDPerHour
		}
		return out[i].Key < out[j].Key
	})
	return out
}

func nodeReady(n *corev1.Node) bool {
	for _, c := range n.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

func gated(pod *corev1.Pod) bool {
	for _, g := range pod.Spec.SchedulingGates {
		if g.Name == names.ProviderSelectionGate {
			return true
		}
	}
	return false
}

// priceExternally prices a claim Nebula does not from ext, if ext has its real Pod. The kubernetes
// provider names that Pod after the claim, in the claim's namespace, so the claim's own name finds
// it; the placeholder keeps the original name and never matches.
//
// What it has cost is that rate times the hours it has run: an estimate either way, and far cheaper
// than asking OpenCost for a lifetime. The clock starts at status.allocatedAt, as Nebula bills its
// own providers, but the manager sets that only on claims it prices, so for these it starts at the
// claim's creation: that counts the few minutes of provisioning too, a slight overstatement. Only a
// claim still billing is priced; a final one has no end time to stop the clock at.
func priceExternally(inst *Instance, c *nebulav1alpha1.NodeClaim, ext func(string, string, string) (float64, bool), clusterIn map[string]string, now time.Time) {
	if inst.CostTracked || ext == nil || !accrues(c) {
		return
	}
	rate, ok := ext(clusterIn[c.Spec.Region], c.Spec.PodRef.Namespace, c.Name)
	if !ok {
		return
	}
	inst.CostTracked, inst.CostSource, inst.PriceUSDPerHour = true, CostSourceOpenCost, &rate
	since := inst.Created
	if inst.AllocatedAt != nil {
		since = *inst.AllocatedAt
	}
	inst.EstimatedCostUSD = rate * max(now.Sub(since).Hours(), 0)
}

func countWaitingPerPool(pools []Pool, waiting []WaitingPod) {
	in := map[string]int{}
	for _, w := range waiting {
		in[w.Pool]++
	}
	for i := range pools {
		pools[i].Waiting = in[pools[i].Name]
	}
}
