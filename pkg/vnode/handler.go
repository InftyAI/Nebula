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

package vnode

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"sync"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/virtual-kubelet/virtual-kubelet/errdefs"
	vknode "github.com/virtual-kubelet/virtual-kubelet/node"
	vkapi "github.com/virtual-kubelet/virtual-kubelet/node/api"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/record"
	statsv1alpha1 "k8s.io/kubelet/pkg/apis/stats/v1alpha1"
	logf "sigs.k8s.io/controller-runtime/pkg/log"

	nebulav1alpha1 "github.com/InftyAI/Nebula/api/v1alpha1"
	"github.com/InftyAI/Nebula/pkg/metrics"
	"github.com/InftyAI/Nebula/pkg/podenv"
	"github.com/InftyAI/Nebula/pkg/provider"
	"github.com/InftyAI/Nebula/pkg/util"
)

// defaultPollInterval is how often we re-list the provider to notice state changes
// (ready, preempted, gone). No provider pushes those events, so polling is the only
// signal. A provider can override the cadence via Capabilities.PollInterval.
const defaultPollInterval = 15 * time.Second

// defaultBlocklistTTL is the base exclusion for a failed placement when the pool sets no
// positive FailoverPolicy.BlocklistTTL (see blocklistTTLOf).
const defaultBlocklistTTL = 30 * time.Second

// blocklistJitter is the largest random delay added to a block's base TTL. Without
// it, every Pod that failed for one scope re-tries the instant the shared entry
// expires and they stampede the same just-freed candidate together.
const blocklistJitter = 30 * time.Second

// specErrorBlockTTL is how long a spec error blocks its candidate for the workload, in place
// of the pool's TTL: the spec will not fix itself in seconds, and a fixed template is a new
// workload anyway (see util.WorkloadKey). Still finite, as the candidate's side can change too.
const specErrorBlockTTL = 10 * time.Minute

// defaultReadyDeadline bounds how long a pod may sit Initializing before the virtual node
// gives up on it.
const defaultReadyDeadline = 10 * time.Minute

// Blocklister records a failed placement so the placement controller fails over to
// the next candidate instead of hot-looping on a provider that just said no. The
// write half of pkg/failover.Blocklist; a nil blocklist is a no-op.
type Blocklister interface {
	Record(prov string, scope provider.BlockScope, ttl time.Duration)
}

// defaultProvisionTimeout bounds one Provision call, so a hung backend cannot pin a
// pod-controller worker forever. A backstop, not a tuning knob: it is what a provider gets
// when it declares nothing, and an API that accepts a create takes seconds, not minutes.
// Short on purpose — the cost of waiting is a pinned worker and a Pod learning nothing,
// while the cost of giving up early is one retry of an idempotent call.
//
// A provider that genuinely needs longer raises it via Capabilities.ProvisionTimeout: AWS
// sweeps a region's zones, Modal blocks on an image build.
const defaultProvisionTimeout = 30 * time.Second

// Handler bridges one provider into the virtual kubelet. Provision creates the instance while
// the Pod is still gated (the Provisioner calls it); once the Pod binds, GetPod adopts it and
// DeletePod terminates it.
//
// Leak-safety: Provision records the instance id on the NodeClaim before reporting success,
// so a paid instance is always reachable for teardown, and Provision is idempotent on
// ClaimName, so a retry after a crash adopts the existing instance instead of creating a
// second.
type Handler struct {
	prov provider.Provider

	// client patches the endpoint annotation onto the Pod's metadata. VK persists only
	// the status subresource, so metadata needs a write of its own. Nil in tests, where
	// the annotation stays on the in-memory Pod.
	client kubernetes.Interface

	// blocklist records failed placements so placement fails over (zone → region →
	// tier). Shared with every other handler and the placement controller. Nil is a
	// no-op.
	blocklist Blocklister

	// cluster resolves the NodePool and NodeClaim behind a Pod: the pool's POLICY and
	// placement's DECISION, both read from cluster state rather than from a copy carried on
	// the Pod. Unlike blocklist, nil is NOT a no-op: provisioning refuses without it,
	// because the alternative is enforcing a containment policy nobody has read (see
	// poolFor and claimFor).
	cluster Cluster

	// env resolves a Pod's environment before Provision, from this node's informer caches,
	// which have synced by then (see Runner.EnvCaches). Nil only in tests, which pass literal env.
	env      podenv.Resources
	recorder record.EventRecorder

	// startedAt is when this node started serving, after leader election. Only a claim made
	// since then arms the ready duration (see placement.provisioningAt).
	startedAt time.Time

	mu sync.Mutex

	// tracked is the poll loop's work list and what GetPod/GetPodStatus serve, keyed by
	// namespace/name.
	//
	// INVARIANT: only pods the provider has acknowledged (Provision returned an id), or
	// already terminal ones. Never one with Provision still in flight — reconcileOnce
	// writes Terminated for any tracked pod missing from List(), which for a live
	// provision is wrong and unrecoverable.
	tracked map[string]*trackedPod

	// storeSeq numbers stores into tracked, only so a poll tick can tell which pods were
	// stored after its List began: such a pod can be missing from that List while alive,
	// so the List is no verdict on it (see reconcileOnce).
	storeSeq uint64

	notify func(*corev1.Pod)

	// nowFn, pollEvery and readyDeadline are seams for tests. readyDeadline is
	// defaultReadyDeadline in production and <=0 disables the deadline entirely.
	nowFn         func() metav1.Time
	pollEvery     time.Duration
	readyDeadline time.Duration

	// jitterFn returns the delay added to a block's base TTL (see recordBlock). A seam
	// so tests can pin it to 0 and assert an exact TTL.
	jitterFn func() time.Duration
}

// trackedPod is the local record of one pod we provisioned for: the Pod itself, plus
// the instance id (for Terminate) and the claim name (to match it against the
// provider's List while polling).
type trackedPod struct {
	pod       *corev1.Pod
	claimName string
	instance  string
	storeSeq  uint64 // see Handler.storeSeq
	// patchedMeta is what VK has already patched onto the Pod in the API server. notify
	// fires every poll tick for the pod's whole life, and the pod it hands us is our own
	// stamped copy — which always carries these values, so it cannot say whether they ever
	// reached etcd. This is that answer, narrowing the patch to the ticks where one
	// actually changed (see persistMetadata).
	//
	// A cache, not a record: losing it on a restart costs one redundant patch, never a
	// lost value, since the annotations live in etcd. Holds no credential — see
	// persistCredential.
	patchedMeta podMeta

	// initializingAt is when the instance was first observed Initializing, and arms the
	// readiness deadline (see readyExpired). Deliberately NOT placement.provisioningAt: it
	// measures the boot alone, so a provision that took minutes does not eat the budget.
	//
	// Level-triggered, not one-shot like provisioningAt: it is cleared whenever the
	// instance is not Pending, so the clock tracks the CURRENT Initializing spell. A pod
	// re-adopted after a restart therefore gets a full budget from its first observed tick,
	// which is the safe direction — the alternative, exempting it forever, disables the
	// deadline for exactly the pods a restart left stuck.
	initializingAt time.Time

	// placement is what this pod was provisioned against. Two readers: the poll loop files
	// the ready duration under the same dimensions as the provision counters, and DeletePod
	// takes the region the instance is reachable in. Nil only for CreatePod's failed Pod.
	placement *placement
}

// placement is the decision one provision was issued against: the two facts the Pod itself
// cannot supply, read from the NodeClaim at adoption. Kept rather than re-read where it is
// used, because the poll loop holds h.mu while it observes, and because the claim can be
// deleted while its instance is still tracked.
//
// Nil means "unknown". Its readers degrade rather than guess: no ready sample is filed, and
// teardown falls back to reading the claim.
type placement struct {
	region string
	tier   nebulav1alpha1.CapacityType

	// provisioningAt is when the claim the Pod landed on was created. It arms the one
	// metrics.InstanceReadyDuration observation the poll loop makes on the first
	// Running, and is consumed by it, so zero means "do not observe" for either reason:
	//
	//   - never armed: the claim predates this process (see Handler.startedAt), so its
	//     instance may have been Running for days, and its age would read as boot time;
	//   - already spent: the poll loop sees Running every tick for the pod's whole life,
	//     so a still-armed token would fire per tick with a growing duration, measuring
	//     longevity instead of readiness.
	//
	// Known bias: a Pod still booting across a restart never contributes, so the histogram
	// under-samples the slowest boots.
	provisioningAt time.Time
}

// podMeta is the Pod metadata the virtual kubelet owns: the annotations it is the sole
// writer of, both flowing outward to readers (operators, logship) rather
// than in. Named fields rather than a map keyed by annotation because the set is fixed and
// small, and the compiler should be the one that knows it.
//
// Every field is optional and "" means "VK does not know this yet" — never "clear it". The
// two are learned independently: a provider that mints an address at create knows both at
// once, while one whose address only exists after boot learns the id at create and the
// endpoint from a later poll.
type podMeta struct {
	endpoint   string
	instanceID string
}

// annotations renders the set fields as a merge-patch body. Unset ones are omitted, so a
// patch can only ever add or update — the annotations are never cleared from here.
func (m podMeta) annotations() map[string]string {
	out := make(map[string]string, 2)
	if m.endpoint != "" {
		out[nebulav1alpha1.EndpointAnnotation] = m.endpoint
	}
	if m.instanceID != "" {
		out[nebulav1alpha1.InstanceIDAnnotation] = m.instanceID
	}
	return out
}

// empty reports whether m carries nothing worth writing.
func (m podMeta) empty() bool { return m.endpoint == "" && m.instanceID == "" }

// minus drops the fields done already holds, leaving only what a patch still has to say.
func (m podMeta) minus(done podMeta) podMeta {
	if m.endpoint == done.endpoint {
		m.endpoint = ""
	}
	if m.instanceID == done.instanceID {
		m.instanceID = ""
	}
	return m
}

// NewHandler builds a Handler for one provider backend. The poll cadence comes from
// Capabilities.PollInterval, falling back to defaultPollInterval. blocklist (failover
// recording) and client (the endpoint patch) may both be nil; cluster may not, for anything
// that provisions — see poolFor and claimFor.
func NewHandler(
	prov provider.Provider, client kubernetes.Interface, blocklist Blocklister, cluster Cluster,
) *Handler {
	poll := prov.Capabilities().PollInterval
	if poll <= 0 {
		poll = defaultPollInterval
	}
	return &Handler{
		prov:          prov,
		client:        client,
		blocklist:     blocklist,
		cluster:       cluster,
		tracked:       make(map[string]*trackedPod),
		nowFn:         metav1.Now,
		pollEvery:     poll,
		readyDeadline: defaultReadyDeadline,
		// rand/v2's top-level source is auto-seeded and safe for concurrent use, so
		// every handler draws an independent jitter without shared seeding.
		jitterFn: func() time.Duration { return time.Duration(rand.Int64N(int64(blocklistJitter))) },
	}
}

// Compile-time proof the Handler satisfies the VK interfaces we rely on.
var (
	_ vknode.PodLifecycleHandler = (*Handler)(nil)
	_ vknode.PodNotifier         = (*Handler)(nil)
)

func key(namespace, name string) string { return namespace + "/" + name }

// CreatePod is reached only when GetPod found nothing to adopt: the Pod is bound, but its
// NodeClaim records no instance, or the provider no longer has it. Provisioning happens before
// bind (see Provision), and a bound Pod cannot go back, so it fails.
//
// Stored, so GetPod answers and virtual-kubelet does not call CreatePod again; the entry
// leaves with the Pod (see DeletePod).
func (h *Handler) CreatePod(ctx context.Context, pod *corev1.Pod) error {
	err := fmt.Errorf("no instance to adopt for Pod %s/%s: it was lost before the Pod started",
		pod.Namespace, pod.Name)
	logf.FromContext(ctx).WithName("vnode-handler").Error(err, "Pod marked Failed",
		"provider", h.prov.Name(), "pod", key(pod.Namespace, pod.Name))
	h.markStatus(pod, corev1.PodFailed, reasonProvisionFailed, err.Error())
	h.store(pod, util.ClaimName(pod.Namespace, pod.Name), "", nil)
	h.emit(pod)
	return err
}

// literalEnv returns the first container's env as virtual-kubelet passes it to CreatePod. Only
// literal values are accepted, and a later entry overrides an earlier one, as in the kubelet.
func literalEnv(pod *corev1.Pod) (map[string]string, error) {
	if len(pod.Spec.Containers) == 0 {
		return nil, nil
	}
	c := pod.Spec.Containers[0]
	if len(c.EnvFrom) > 0 {
		return nil, errors.New("the container's envFrom is unresolved")
	}
	var out map[string]string
	for _, e := range c.Env {
		if e.ValueFrom != nil {
			return nil, fmt.Errorf("env %q still refers to its source", e.Name)
		}
		if out == nil {
			out = make(map[string]string, len(c.Env))
		}
		out[e.Name] = e.Value
	}
	return out, nil
}

// persistCredential writes the bearer token, plus the address it authenticates against,
// into a Secret.
//
// Only the secret half. The address is published on the Pod (see setEndpoint), but a
// token cannot travel that way: an annotation is readable with `get pod` and lands
// unencrypted in etcd. So it goes to an access-controlled Secret, with the URL alongside
// it so the pair is usable from one object.
//
// One-shot and unrepeatable: minting is create-only with no read-back, so a failed write
// cannot be retried, here or later. That is the difference from the address, which the
// poll loop keeps re-offering until it lands.
//
// An empty url means the provider mints no credential (AWS, whose address is only known
// at boot); an empty token means an address with nothing to authenticate. Either way
// there is nothing to write.
//
// Best-effort: a nil client (tests) is a no-op, failures are logged without the token.
func (h *Handler) persistCredential(ctx context.Context, pod *corev1.Pod, url, token string) {
	if h.client == nil || url == "" || token == "" {
		return
	}
	h.createConnectSecret(ctx, pod, url, token)
}

// UpdatePod is a no-op on the instance: its shape is immutable once provisioned (recovery
// from any change is delete-and-recreate). It only refreshes the tracked copy, which is
// what GetPod serves and the poll loop re-emits.
func (h *Handler) UpdatePod(_ context.Context, pod *corev1.Pod) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	if tp, ok := h.tracked[key(pod.Namespace, pod.Name)]; ok {
		// Preserve status and the endpoint if this API-server copy predates our writes.
		// persistMetadata recovers the instance ID from tp.instance instead.
		status := tp.pod.Status
		endpoint := tp.pod.Annotations[nebulav1alpha1.EndpointAnnotation]
		tp.pod = pod.DeepCopy()
		tp.pod.Status = status
		setEndpoint(tp.pod, endpoint)
	}
	return nil
}

// DeletePod terminates the external instance and drops the pod from tracking.
// Terminate is idempotent, so a repeated DeletePod (VK may call it more than
// once) is safe.
func (h *Handler) DeletePod(ctx context.Context, pod *corev1.Pod) error {
	h.mu.Lock()
	tp, ok := h.tracked[key(pod.Namespace, pod.Name)]
	instance, region := "", ""
	if ok {
		instance = tp.instance
		if tp.placement != nil {
			region = tp.placement.region
		}
	}
	h.mu.Unlock()

	log := logf.FromContext(ctx).WithName("vnode-handler").WithValues(
		"provider", h.prov.Name(), "pod", key(pod.Namespace, pod.Name), "instanceID", instance)

	// Every adopted pod has a tracked region; CreatePod's failed one has none, so fall back to
	// the NodeClaim, the durable record. Without a region
	// the provider can only search for the instance (see provider.Terminate).
	if region == "" {
		claimName := util.ClaimName(pod.Namespace, pod.Name)
		if claim, err := h.claimFor(ctx, pod, claimName); err != nil {
			log.Info("no recorded region for teardown; the provider must search for the instance",
				"claim", claimName, "reason", err.Error())
		} else {
			region = claim.Spec.Region
		}
	}

	log.Info("terminating external instance", "region", region)
	if err := h.prov.Terminate(ctx, instance, region); err != nil {
		// The leak-risk path: VK retries DeletePod, and if that never succeeds the
		// NodeClaim backstop is the last line of defense. Log loudly.
		log.Error(err, "terminate failed; external instance may still be running (NodeClaim backstop will retry)")
		return err
	}

	// Report a terminal status, then forget the pod. VK expects the containers
	// and pod to reach a terminal state after DeletePod.
	log.Info("external instance terminated")
	h.markStatus(pod, corev1.PodSucceeded, "Terminated", "external instance terminated")
	pod.DeletionTimestamp = ptrNow(h.nowFn())
	h.emit(pod)

	h.mu.Lock()
	delete(h.tracked, key(pod.Namespace, pod.Name))
	h.mu.Unlock()
	return nil
}

// GetPod returns the tracked pod, adopting it on a cold map.
//
// virtual-kubelet calls GetPod before CreatePod and calls UpdatePod instead when it returns a
// Pod, so this is where a bound Pod meets the instance Provision created for it, on its first
// bind and after a restart alike. The instance is the one its NodeClaim records, never one
// found by name: claim names can collide across namespaces (see util.ClaimName), ids cannot.
//
// "Nothing to adopt" and "could not tell" stay DISTINCT. virtual-kubelet discards this error
// and branches on nil-ness alone, so a nil Pod on a failed read would call CreatePod and fail a
// healthy Pod. A read that fails returns a non-nil stub WITH the error instead: the stub
// suppresses the create, the error makes the delete path requeue, and both wait for the next
// sync.
func (h *Handler) GetPod(ctx context.Context, namespace, name string) (*corev1.Pod, error) {
	h.mu.Lock()
	tp, ok := h.tracked[key(namespace, name)]
	h.mu.Unlock()
	if ok {
		return tp.pod.DeepCopy(), nil
	}

	claim := util.ClaimName(namespace, name)
	log := logf.FromContext(ctx).WithName("vnode-handler").WithValues(
		"provider", h.prov.Name(), "pod", key(namespace, name), "claim", claim)
	unknown := func(err error) (*corev1.Pod, error) {
		log.Error(err, "cannot tell whether this Pod has an instance; holding off create and delete")
		stub := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
		return stub, fmt.Errorf("instance of pod %s/%s unknown: %w", namespace, name, err)
	}
	notFound := errdefs.NotFoundf("pod %s/%s not found on virtual node", namespace, name)

	if h.cluster == nil {
		return unknown(errors.New("no cluster reader configured"))
	}
	nc, err := h.cluster.Claim(ctx, claim)
	if apierrors.IsNotFound(err) {
		return nil, notFound
	}
	if err != nil {
		return unknown(err)
	}
	if nc.Spec.PodRef.Namespace != namespace || nc.Spec.PodRef.Name != name {
		return nil, notFound
	}
	if nc.Status.InstanceID == "" {
		// Provision writes the id before the gate comes off, so this is a cache that has not
		// caught up with that write yet.
		return unknown(fmt.Errorf("NodeClaim %q records no instance yet", claim))
	}
	inst, err := h.prov.Get(ctx, nc.Status.InstanceID, nc.Spec.Region)
	if err != nil {
		return unknown(err)
	}
	if inst == nil || inst.ClaimName != claim {
		return nil, notFound
	}

	// From the claim alone: an address observed but not yet written there reaches the Pod
	// with the next tick's claim write (see recordEndpoints).
	endpoint := nc.Status.Endpoint
	place := &placement{region: nc.Spec.Region, tier: nc.Spec.CapacityType}
	if nc.CreationTimestamp.After(h.startedAt) {
		place.provisioningAt = nc.CreationTimestamp.Time
	}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Namespace: namespace, Name: name}}
	applyState(pod, inst.State, inst.Endpoint, h.nowFn())
	setEndpoint(pod, endpoint)
	setInstanceID(pod, inst.ID)
	h.store(pod, claim, inst.ID, place)
	log.Info("adopted instance", "instanceID", inst.ID, "state", inst.State)
	return pod.DeepCopy(), nil
}

// GetPodStatus returns the tracked pod's status.
func (h *Handler) GetPodStatus(_ context.Context, namespace, name string) (*corev1.PodStatus, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	tp, ok := h.tracked[key(namespace, name)]
	if !ok {
		return nil, errdefs.NotFoundf("pod %s/%s not found on virtual node", namespace, name)
	}
	return tp.pod.Status.DeepCopy(), nil
}

// GetPods returns every pod this virtual node is tracking.
func (h *Handler) GetPods(_ context.Context) ([]*corev1.Pod, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	pods := make([]*corev1.Pod, 0, len(h.tracked))
	for _, tp := range h.tracked {
		pods = append(pods, tp.pod.DeepCopy())
	}
	return pods, nil
}

// NotifyPods registers the async status callback and starts the poll loop. VK calls it
// once at startup; the loop runs until ctx is cancelled.
//
// We WRAP VK's callback: its status path writes only the /status subresource (see
// statusPods) and drops metadata changes on the same object, but the endpoint has to live on
// metadata (PodIP cannot hold a DNS name — see applyState) and so does the instance id. So
// the wrapper writes that metadata first, then hands the same Pod to VK. Every status push
// therefore also reconciles how the workload is reached and which instance backs it.
func (h *Handler) NotifyPods(ctx context.Context, cb func(*corev1.Pod)) {
	h.mu.Lock()
	h.notify = func(pod *corev1.Pod) {
		h.persistMetadata(ctx, pod)
		cb(pod)
	}
	h.mu.Unlock()

	go h.pollLoop(ctx)
}

// pollLoop periodically reconciles tracked pods against the provider's live
// instance list and pushes any status change through the notify callback.
func (h *Handler) pollLoop(ctx context.Context) {
	log := logf.FromContext(ctx).WithName("vnode-poll").WithValues("provider", h.prov.Name())
	log.Info("poll loop started", "interval", h.pollEvery.String())
	t := time.NewTicker(h.pollEvery)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			log.Info("poll loop stopped")
			return
		case <-t.C:
			h.reconcileOnce(ctx)
		}
	}
}

// reconcileOnce lists the provider once and updates every tracked pod from its matching
// instance (matched by claim name, 1:1 with a pod). A tracked pod absent from the list is
// treated as terminated — preempted, or torn down externally.
//
// A List error is logged and retried next tick rather than swallowed: a provider whose
// List always fails would otherwise strand every pod in its last status with no signal.
func (h *Handler) reconcileOnce(ctx context.Context) {
	log := logf.FromContext(ctx).WithName("vnode-poll").WithValues("provider", h.prov.Name())
	h.mu.Lock()
	listSeq := h.storeSeq
	h.mu.Unlock()
	// Before List, for the same reason as listSeq: a claim deleted and recreated while List is
	// in flight then conflicts on its resourceVersion, instead of the new claim being written
	// the old instance.
	claims := h.claimsSnapshot(ctx)
	instances, err := h.prov.List(ctx)
	// The tick doubles as the credential probe: it runs on a cadence through the provider's
	// auth path, so a token that dies mid-life shows up here every tick.
	metrics.RecordProviderAuth(h.prov.Name(), err)
	if err != nil {
		log.Error(err, "provider List failed; tracked pod statuses will not advance this tick")
		return // transient; retry on the next tick
	}
	byClaim := make(map[string]provider.Instance, len(instances))
	for _, inst := range instances {
		byClaim[inst.ClaimName] = inst
	}

	h.mu.Lock()
	trackedCount := len(h.tracked)
	emit := make([]*corev1.Pod, 0, trackedCount)
	// failed are placements to block once the lock is released: the TTL comes from the
	// pod's NodePool, and that read does not belong under h.mu.
	var failed []failedPlacement
	var observed []observedEndpoint
	updated, finished, gone := 0, 0, 0
	for _, tp := range h.tracked {
		inst, present := byClaim[tp.claimName]
		before := statusSignature(tp.pod)
		switch {
		// No reverse for a terminal or deleting pod.
		case util.Finished(tp.pod.Status.Phase) || !tp.pod.DeletionTimestamp.IsZero():
			finished++
		case !present && tp.storeSeq > listSeq:
			// Stored while List was in flight; the next tick decides.
		case !present:
			gone++
			applyState(tp.pod, provider.InstanceTerminated, "", h.nowFn())
		case inst.State == provider.InstanceFailed && inst.Err != nil:
			// A failure the provider gave a reason for: the Provision error path, arriving
			// late, so classified and blocked alike. Failing the Pod is once only, as Finished
			// freezes it above.
			updated++
			err := fmt.Errorf("external instance failed: %w", inst.Err)
			log.Info("external instance failed; failing the pod",
				"pod", key(tp.pod.Namespace, tp.pod.Name), "instanceID", tp.instance, "error", err.Error())
			applyClassifiedFailure(tp.pod, err.Error(), h.nowFn())
			failed = append(failed, failedPlacement{
				pod: tp.pod.DeepCopy(), claim: tp.claimName, region: inst.Region, err: err,
			})
		default:
			updated++
			state := inst.State
			if waited, over := h.readyExpired(tp, state); over {
				// Failing the Pod is the whole action: teardown follows from the
				// terminal phase, via the reap (see readyExpired).
				log.Info("readiness deadline exceeded; failing the pod",
					"pod", key(tp.pod.Namespace, tp.pod.Name), "instanceID", tp.instance,
					"waited", waited.Round(time.Second).String(), "deadline", h.readyDeadline.String())
				applyReadinessTimeout(tp.pod, waited, h.nowFn())
				break
			}
			applyState(tp.pod, state, inst.Endpoint, h.nowFn())
			// Empty for a provider that published at create, which must not clear it.
			if ep := inst.Endpoint; ep != "" && ep != tp.pod.Annotations[nebulav1alpha1.EndpointAnnotation] &&
				tp.pod.UID != "" {
				observed = append(observed, observedEndpoint{
					pod: tp.pod.DeepCopy(), claim: tp.claimName, instance: tp.instance, endpoint: ep,
				})
			}
			h.observeReady(tp, state)
		}
		// Log before -> after every tick: a differing pair is the lifecycle moving
		// (Provisioning -> Initializing -> Running, or -> Terminated), an equal pair
		// confirms the pod is still being observed rather than stuck.
		log.V(1).Info("observed pod status",
			"pod", key(tp.pod.Namespace, tp.pod.Name), "before", before,
			"after", statusSignature(tp.pod))
		emit = append(emit, tp.pod.DeepCopy())
	}
	notify := h.notify
	h.mu.Unlock()

	for _, b := range failed {
		pool, err := h.poolFor(ctx, b.pod)
		if err != nil {
			pool = nil // the default TTL; a block with the wrong length beats no block
		}
		// The tier the instance was placed under, from the claim that recorded it, so a
		// late Spot shortage blocks Spot alone, as a failed Provision would.
		if nc, err := h.claimFor(ctx, b.pod, b.claim); err == nil {
			b.err = provider.WithTier(nc.Spec.CapacityType, b.err)
		}
		h.recordBlock(ctx, b.pod, b.region, blocklistTTLOf(pool), b.err)
	}

	// V(1) so a healthy steady state stays quiet. updated, finished and gone split the tracked
	// pods between them. All of them gone means the claim names don't line up with what List
	// returns — the classic "provisioned but never Running"; finished keeps that reading valid,
	// since a finished or deleting pod is never matched and would otherwise look the same.
	log.V(1).Info("poll tick",
		"listedInstances", len(instances), "trackedCount", trackedCount,
		"updated", updated, "finished", finished, "gone", gone)

	// Re-emit EVERY tracked pod each tick, which makes status propagation
	// level-triggered. VK dedups an emit against the last status IT received from us,
	// never against the API server, so one dropped UpdateStatus (a conflict, cache lag)
	// leaves VK believing it delivered that status — and an edge-triggered loop never
	// re-sends it, wedging the Pod on a stale status (instance Running, Pod still
	// Pending). Re-handing the unchanged status is cheap (dedup, no API write) and arms
	// VK's own drift correction: the dedup sets lastPodStatusUpdateSkipped, so the next
	// resync notices the API server disagrees and re-issues the write.
	//
	// It is NOT free at fleet scale, though: each emit is one rate-limited Enqueue on VK's
	// status queue, so N tracked pods offer N items per tick and the queue has to be sized
	// above that (see podQueueRate).
	if notify != nil {
		for _, p := range emit {
			notify(p)
		}
	}

	// After the emits, so a slow or conflicting claim write never delays a Pod's status.
	h.recordEndpoints(ctx, observed)
	h.recordClaims(ctx, claims, instances)
}

// observedEndpoint is an address the poll loop saw that the tracked Pod does not carry yet.
// pod is a copy, for its UID.
type observedEndpoint struct {
	pod                       *corev1.Pod
	claim, instance, endpoint string
}

// recordEndpoints writes each observed address onto its claim, and only then onto the tracked
// Pod, which the next tick emits: the claim is the source (see NodeClaimStatus.Endpoint), so the
// Pod never shows an address its claim lacks. A failed write is retried by the next tick, which
// observes the same difference.
func (h *Handler) recordEndpoints(ctx context.Context, observed []observedEndpoint) {
	log := logf.FromContext(ctx).WithName("vnode-poll").WithValues("provider", h.prov.Name())
	sem := make(chan struct{}, claimWriters)
	var wg sync.WaitGroup
	for _, o := range observed {
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := h.recordObservedEndpoint(ctx, o); err != nil {
				log.V(1).Info("could not record the endpoint on its NodeClaim", "claim", o.claim, "error", err.Error())
				return
			}
			h.mu.Lock()
			defer h.mu.Unlock()
			if tp, ok := h.tracked[key(o.pod.Namespace, o.pod.Name)]; ok && tp.instance == o.instance {
				setEndpoint(tp.pod, o.endpoint)
			}
		}()
	}
	wg.Wait()
}

func (h *Handler) recordObservedEndpoint(ctx context.Context, o observedEndpoint) error {
	nc, err := h.claimFor(ctx, o.pod, o.claim)
	if err != nil {
		return err
	}
	base := nc.DeepCopy()
	if !recordEndpoint(nc, o.instance, o.endpoint) {
		return nil
	}
	return h.cluster.PatchClaimStatus(ctx, nc, base)
}

// claimsSnapshot lists this provider's claims for recordClaims. Nil on error, which skips
// recording for this tick rather than the whole tick.
func (h *Handler) claimsSnapshot(ctx context.Context) []nebulav1alpha1.NodeClaim {
	if h.cluster == nil {
		return nil
	}
	claims, err := h.cluster.Claims(ctx, h.prov.Name())
	if err != nil {
		logf.FromContext(ctx).WithName("vnode-poll").WithValues("provider", h.prov.Name()).
			Error(err, "cannot list NodeClaims; their instance facts will not advance this tick")
		return nil
	}
	return claims
}

// claimWriters bounds recordClaims' concurrent status writes. They share the manager's client
// rate budget with every controller, so wider only queues inside this process.
const claimWriters = 8

// recordClaims carries this tick's List onto the claims of the Pods this handler tracks. The id
// is the one Provision returned (or re-adoption found), never read from List by claim name: a
// name outlives its instance (RunPod lists an EXITED pod, a deleted kubernetes Pod drains), and
// recordInstance never replaces an id. List only says whether that instance holds capacity.
// The claim must also serve the tracked Pod's UID, as claimFor checks: an entry outlives its Pod
// when DeletePod fails, and a recreated Pod's claim takes the same name. Only changes are
// written; failed writes are redone next tick.
func (h *Handler) recordClaims(
	ctx context.Context, claims []nebulav1alpha1.NodeClaim, instances []provider.Instance,
) {
	byID := make(map[string]provider.Instance, len(instances))
	for _, inst := range instances {
		byID[inst.ID] = inst
	}
	type served struct{ instance, podUID string }
	h.mu.Lock()
	tracked := make(map[string]served, len(h.tracked))
	for _, tp := range h.tracked {
		if tp.instance != "" && tp.pod.UID != "" {
			tracked[tp.claimName] = served{tp.instance, string(tp.pod.UID)}
		}
	}
	h.mu.Unlock()

	log := logf.FromContext(ctx).WithName("vnode-poll").WithValues("provider", h.prov.Name())
	sem := make(chan struct{}, claimWriters)
	var wg sync.WaitGroup
	for i := range claims {
		t, ok := tracked[claims[i].Name]
		if !ok || claims[i].Spec.PodRef.UID != t.podUID {
			continue
		}
		id := t.instance
		inst, listed := byID[id]
		allocated := listed && holdsCapacity(inst.State)
		nc := &claims[i]
		sem <- struct{}{}
		wg.Add(1)
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			if err := h.recordClaim(ctx, nc, id, allocated); err != nil {
				log.V(1).Info("could not record the instance on its NodeClaim", "claim", nc.Name, "error", err.Error())
			}
		}()
	}
	wg.Wait()
}

// recordClaim writes recordInstance's facts onto nc when they change anything. A conflict
// means another writer moved the claim since the read, and the next tick recomputes from the
// fresher copy.
func (h *Handler) recordClaim(ctx context.Context, nc *nebulav1alpha1.NodeClaim, id string, allocated bool) error {
	base := nc.DeepCopy()
	if !recordInstance(nc, id, allocated) {
		return nil
	}
	return h.cluster.PatchClaimStatus(ctx, nc, base)
}

// readyExpired maintains the not-usable clock and reports whether it has run past the
// deadline, with how long the pod has been there. It counts InstancePending and
// InstanceNotReady alike, so a workload that never comes up and one that stops being ready
// both fail once unusable for the whole deadline; Running resets it, so a brief unready spell
// costs nothing. InstanceProvisioning is not counted: a wait for capacity is the provider's
// to bound (the Kubernetes provider's bindTimeout), and the budget is for booting.
//
// It anchors on the FIRST observation of a not-usable state, not on provisioningAt: the
// provision call is bounded separately (see defaultProvisionTimeout), so measuring from
// there would spend the readiness budget on a box that had barely started booting. Any
// other state RESETS the clock rather than merely pausing it — a demoted pod gets a fresh
// budget, and Failed/Terminated keep the more specific reason the provider gave.
//
// The caller only fails the pod; teardown follows from the terminal phase, via the reap.
//
// KNOWN GAP: a bare pod (no controlling owner) is deliberately retained by the reaper as a
// record, and the claim's backstop only fires once the Pod object is gone — so its instance
// keeps billing until a human deletes the Pod. Not a regression (an unreadable readiness
// signal leaked the same instance before, by never going terminal at all), and not fixed:
// closing it means terminating from here, by claim name when the id is unknown.
//
// Measured with time.Since rather than h.nowFn for the reason observeReady gives.
//
// Callers must hold h.mu.
func (h *Handler) readyExpired(tp *trackedPod, state provider.InstanceState) (time.Duration, bool) {
	if state != provider.InstancePending && state != provider.InstanceNotReady {
		tp.initializingAt = time.Time{}
		return 0, false
	}
	if h.readyDeadline <= 0 {
		return 0, false
	}
	// First tick at Initializing: start the clock, never expire on the same tick.
	if tp.initializingAt.IsZero() {
		tp.initializingAt = time.Now()
		return 0, false
	}
	waited := time.Since(tp.initializingAt)
	return waited, waited > h.readyDeadline
}

// observeReady records the end-to-end provisioning wait the first time an instance
// reports Running. The poll loop is the only place that number exists, since a
// provider's create returns long before the instance is usable.
//
// It measures with time.Since, not h.nowFn: nowFn is the STATUS clock, which a test may
// pin to a fixed instant, and subtracting a real start time from a pinned now would give
// a nonsense duration.
//
// ONE-SHOT — it consumes placement.provisioningAt, whose zero value covers both "never
// armed" and "already recorded". That guard also keeps the poll loop cheap: labels are
// rendered behind it, so at most once per pod, never per tick.
//
// Callers must hold h.mu.
func (h *Handler) observeReady(tp *trackedPod, state provider.InstanceState) {
	p := tp.placement
	if state != provider.InstanceRunning || p == nil || p.provisioningAt.IsZero() {
		return
	}
	metrics.ObserveReady(h.metricLabels(tp.pod, p.region, p.tier), time.Since(p.provisioningAt))
	p.provisioningAt = time.Time{} // spent; never observe this pod again
}

// setEndpoint stamps a reachable address onto the Pod's annotation — the one assignment
// site, wherever the address came from. persistMetadata then patches it to the API
// server (PodIP cannot hold a DNS name — see applyState).
//
// Callers, and what each knows:
//
//   - GetPod — an address MINTED at create (Modal's connect URL, which exists before the
//     sandbox does and is never reported again), held from Provision until adoption;
//   - reconcileOnce — one OBSERVED at boot (AWS assigns a public DNS name only once EC2
//     has one, so it can only arrive on the read path);
//   - UpdatePod — nothing new; it re-applies what VK's replacement Pod may have dropped.
//
// An empty address is ignored, not cleared, which is what lets those coexist: a provider
// that published at create and reports no observed endpoint never erases a working
// address. Never a credential — see persistCredential.
//
// Callers stamping a tracked pod's own Pod must hold h.mu.
func setEndpoint(pod *corev1.Pod, endpoint string) {
	setAnnotation(pod, nebulav1alpha1.EndpointAnnotation, endpoint)
}

// setInstanceID stamps the provider's instance id on the Pod. One stamping site — GetPod's
// adoption — and, unlike the endpoint, no read-path site that re-applies it every tick, which
// is why persistMetadata falls back to trackedPod.instance. Anything that drops the
// annotation from a tracked copy depends on that fallback to recover.
//
// It rides the Pod for the Pod's readers only (see InstanceIDAnnotation); the claim records
// its own copy from the provider. Same never-cleared rule as the endpoint.
func setInstanceID(pod *corev1.Pod, id string) {
	setAnnotation(pod, nebulav1alpha1.InstanceIDAnnotation, id)
}

// setAnnotation writes one annotation on the Pod, ignoring an empty value rather than
// clearing what is there, and skipping a value already current. Callers stamping a tracked
// pod's own Pod must hold h.mu.
func setAnnotation(pod *corev1.Pod, key, value string) {
	if value == "" || pod.Annotations[key] == value {
		return
	}
	if pod.Annotations == nil {
		pod.Annotations = map[string]string{}
	}
	pod.Annotations[key] = value
}

// statusSignature is a compact rendering of the status fields the poll loop reports,
// logged before/after each tick. It goes beyond Phase because reason, readiness and the
// assigned IP all move WITHIN one phase, which a phase-only view would hide. Keep in
// sync with what applyState writes.
func statusSignature(pod *corev1.Pod) string {
	ready := corev1.ConditionUnknown
	for i := range pod.Status.Conditions {
		if pod.Status.Conditions[i].Type == corev1.PodReady {
			ready = pod.Status.Conditions[i].Status
			break
		}
	}
	return string(pod.Status.Phase) + "|" + pod.Status.Reason + "|" + string(ready) + "|" + pod.Status.PodIP
}

// store records/updates the tracked pod under lock. place arms the ready-duration
// observation (see placement.provisioningAt); pass nil from any path that cannot know it —
// a re-adoption, or an already-terminal pod.
func (h *Handler) store(pod *corev1.Pod, claim, instance string, place *placement) {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.storeSeq++
	h.tracked[key(pod.Namespace, pod.Name)] = &trackedPod{
		pod:       pod.DeepCopy(),
		claimName: claim,
		instance:  instance,
		storeSeq:  h.storeSeq,
		placement: place,
	}
}

// metricLabels renders the provisioning metric labels for one provision. The shape comes
// off the Pod; where and on what terms it ran comes from the caller, which read it from the
// NodeClaim (see claimFor).
//
// Type and count stay SEPARATE here, unlike recordBlock, which files the joined pool key:
// a blocklist needs one opaque key so an H100:8 shortage never excludes H100:1, while a
// metric needs two dimensions to be aggregated either way.
func (h *Handler) metricLabels(
	pod *corev1.Pod, region string, tier nebulav1alpha1.CapacityType,
) metrics.Labels {
	accel, count, _ := util.AcceleratorRequest(pod)
	return metrics.Labels{
		Provider:         h.prov.Name(),
		Region:           region,
		CapacityType:     string(tier),
		Accelerator:      accel,
		AcceleratorCount: count,
	}
}

// emit pushes a status update through the notify callback if one is registered.
func (h *Handler) emit(pod *corev1.Pod) {
	h.mu.Lock()
	notify := h.notify
	h.mu.Unlock()
	if notify != nil {
		notify(pod.DeepCopy())
	}
}

// persistMetadata writes the annotations VK owns — the address and the instance id — from
// the emitted Pod to the API server. It is the write half for whichever path stamped them
// (see setEndpoint, setInstanceID), and runs inside the notify wrapper, just before VK's
// status callback, which would drop these metadata changes.
//
// Both in ONE patch: they are usually stamped together at adoption, and a second write per
// Pod would be a second round trip on the provisioning path for a value that fits beside
// the first.
//
// Because the poll loop re-emits every pod each tick, this is also the retry for any failed
// patch. It carries no credential — a token is written once on the create path.
//
// It runs per pod per tick, so anything unconditional is multiplied by the whole fleet;
// hence the dedup below.
//
// Best-effort: a nil client (tests) is a no-op, and a failure is retried next tick.
func (h *Handler) persistMetadata(ctx context.Context, pod *corev1.Pod) {
	if h.client == nil {
		return
	}

	want := podMeta{
		endpoint:   pod.Annotations[nebulav1alpha1.EndpointAnnotation],
		instanceID: pod.Annotations[nebulav1alpha1.InstanceIDAnnotation],
	}

	h.mu.Lock()
	// An untracked pod has nothing to compare against, so everything it carries is
	// patched: these annotations are the only place those values reach a reader.
	if tp, tracked := h.tracked[key(pod.Namespace, pod.Name)]; tracked {
		// The ANNOTATION wins: it is the value already offered to readers, so etcd stays the
		// source of truth. trackedPod.instance is the fallback for the paths that hold an id
		// without one ever being stamped on the Pod — a re-adopted pod (see GetPod), and one
		// whose copy UpdatePod replaced from the API server before the patch landed. They are
		// the same value wherever both exist.
		//
		// Load-bearing, not belt-and-braces: nothing re-derives this annotation later (see
		// setInstanceID), so an id missing here is missing for the instance's whole life, and
		// with it status.InstanceID — leaving teardown to search the provider by claim name
		// and logship to skip the Pod entirely.
		if want.instanceID == "" {
			want.instanceID = tp.instance
		}
		want = want.minus(tp.patchedMeta)
	}
	h.mu.Unlock()

	if !want.empty() {
		h.patchMeta(ctx, pod, want)
	}
}

// patchMeta merge-patches VK's metadata onto the Pod, which needs its own write since VK's
// status callback drops metadata. Scoped to the annotations want actually carries, so it
// does not collide with the status write that follows.
//
// The ONLY write of these annotations, and persistMetadata its only caller, so every
// address — minted at create or observed at boot — and every instance id reaches etcd
// through here. Unset fields are omitted rather than sent empty, so nothing here ever
// clears a value: the annotations are where those facts live for the Pod's life.
//
// patchedMeta advances only on success, so a failed patch retries next tick. NotFound is
// ignored — the Pod is gone.
func (h *Handler) patchMeta(ctx context.Context, pod *corev1.Pod, want podMeta) {
	patch, err := json.Marshal(map[string]any{
		"metadata": map[string]any{"annotations": want.annotations()},
	})
	if err != nil {
		// A fixed-shape map cannot realistically fail to marshal; guard anyway so a future
		// change surfaces rather than panics.
		logf.FromContext(ctx).WithName("vnode-handler").Error(err,
			"marshal pod annotation patch", "pod", key(pod.Namespace, pod.Name))
		return
	}
	if _, err := h.client.CoreV1().Pods(pod.Namespace).Patch(
		ctx, pod.Name, types.MergePatchType, patch, metav1.PatchOptions{}); err != nil {
		if !apierrors.IsNotFound(err) {
			logf.FromContext(ctx).WithName("vnode-handler").Error(err,
				"persist pod annotations; the poll loop retries next tick",
				"pod", key(pod.Namespace, pod.Name), "endpoint", want.endpoint,
				"instanceID", want.instanceID)
		}
		return // leave patchedMeta unchanged so the next tick retries
	}

	// Record success so subsequent ticks skip the patch until a value changes. Only the
	// fields this patch carried: an unset one says nothing about what is already there.
	h.mu.Lock()
	if tp, ok := h.tracked[key(pod.Namespace, pod.Name)]; ok {
		if want.endpoint != "" {
			tp.patchedMeta.endpoint = want.endpoint
		}
		if want.instanceID != "" {
			tp.patchedMeta.instanceID = want.instanceID
		}
	}
	h.mu.Unlock()
}

// ConnectSecretName is the Secret holding a Pod's connect credential.
func ConnectSecretName(podName string) string { return podName + "-connect" }

// createConnectSecret writes the instance's connect URL and bearer token to a Secret in
// the Pod's namespace, so a consumer can reach the workload with
// `curl -H "Authorization: Bearer $token" $url`.
//
// A Secret, not an annotation: the token authenticates every request, and an annotation
// would expose it to anyone with `get pod` and store it unencrypted in etcd. The URL
// rides along so the pair is usable from one object.
//
// The ownerReference to the Pod is what reclaims it — deleting the Secret on the
// DeletePod path would leak on every path that skips DeletePod (a force delete, a VK
// outage), the same reason the NodeClaim finalizer exists.
//
// Write-once and unrepeatable: there is nothing to retry WITH, since minting is one-shot
// and cannot be re-read. A failure means no Secret for this instance's life, and the fix
// is to replace the instance, not to poll.
//
// AlreadyExists therefore counts as success: it means a Pod name was reused before the GC
// collected the previous Secret. Overwriting is no better — the old one still belongs to a
// live instance — and the stale copy goes away with its owner.
//
// Failures are logged, never with the token.
func (h *Handler) createConnectSecret(ctx context.Context, pod *corev1.Pod, url, token string) {
	// No UID means a synthesized Pod (GetPod's re-adoption stub), so an ownerReference
	// would be invalid and the Secret never collected. The create path always has the
	// real Pod, so this is a guard, not a case.
	if pod.UID == "" {
		return
	}
	k := key(pod.Namespace, pod.Name)
	log := logf.FromContext(ctx).WithName("vnode-handler")
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ConnectSecretName(pod.Name),
			Namespace: pod.Namespace,
			Labels: map[string]string{
				nebulav1alpha1.ManagedByLabel: nebulav1alpha1.ManagedByValue,
			},
			// UID is what makes this a real ownerReference; a name alone is ignored by
			// the GC.
			OwnerReferences: []metav1.OwnerReference{{
				APIVersion: "v1",
				Kind:       "Pod",
				Name:       pod.Name,
				UID:        pod.UID,
			}},
		},
		Type: corev1.SecretTypeOpaque,
		StringData: map[string]string{
			"token": token,
			"url":   url,
		},
	}
	_, err := h.client.CoreV1().Secrets(pod.Namespace).Create(ctx, secret, metav1.CreateOptions{})
	switch {
	case apierrors.IsAlreadyExists(err):
		return // a Secret under this name already exists; see above
	case err != nil:
		// Loud, because it is not retried: the token cannot be re-minted, so this instance
		// stays credential-less until it is replaced.
		log.Error(err, "write connect secret; the workload's credential is LOST (delete the Pod to re-provision)",
			"pod", k, "secret", ConnectSecretName(pod.Name))
		return
	}
	log.Info("wrote connect secret", "pod", k, "secret", ConnectSecretName(pod.Name))
}

// markStatus sets a coarse pod phase and a single readiness-style condition on
// the passed Pod (which VK then reports to the API server).
func (h *Handler) markStatus(pod *corev1.Pod, phase corev1.PodPhase, reason, msg string) {
	setPhase(pod, phase, reason, msg, h.nowFn())
}

// recordBlock classifies a Provision failure into a BlockScope and records it for baseTTL
// plus jitter, so placement fails over instead of retrying the same candidate. It reports
// whether the error named a scope; with no blocklist wired nothing is recorded either way.
//
// The provider owns the scope: the handler resolves the requested accelerator off the Pod
// (the error does not carry it) and passes it in, but never assembles the scope itself, so
// scope derivation lives in one place per provider.
//
// Because the accelerator is always stamped, blocks err NARROW: a genuinely region-wide
// error is narrowed to this accelerator too, since the error text cannot be told apart
// from an instance-type shortage. The cost is one wasted re-probe by a sibling
// accelerator, which is the right trade — over-broad would exclude serviceable
// accelerators. DenyAll (auth/quota) ignores the accelerator: it fails for all.
func (h *Handler) recordBlock(
	ctx context.Context, pod *corev1.Pod, region string, baseTTL time.Duration, err error,
) bool {
	accel, count, _ := util.AcceleratorRequest(pod)
	accelerator := util.AcceleratorPool(accel, count)
	scope := h.prov.ClassifyProvisionError(err, accelerator, region)

	if scope == (provider.BlockScope{}) {
		// An error we do not know how to blocklist. Do not install a wildcard block that
		// would exclude the whole provider.
		return false
	}
	if scope.Deny == provider.DenyWorkload {
		scope.Workload = util.WorkloadKey(pod)
		baseTTL = specErrorBlockTTL
	}

	// baseTTL + jitter, so Pods that failed for the SAME scope do not all re-probe the
	// just-freed candidate at once. Coalescing keeps the latest expiry, so jittered records
	// spread the shared deadline instead of pinning it.
	ttl := baseTTL + h.jitterFn()
	// The ctx logger, because it carries the virtualNode/provider values attached
	// upstream; a fresh context.Background() would fall back to the global delegate and
	// could be dropped before the real sink is installed.
	logf.FromContext(ctx).WithName("vnode-blocklist").Info(
		"recording blocklist entry for failed placement",
		"provider", h.prov.Name(), "scope", scope, "ttl", ttl.String(), "error", err.Error())
	if h.blocklist != nil {
		h.blocklist.Record(h.prov.Name(), scope, ttl)
	}
	return true
}

// failedPlacement is a placement the poll loop found failed, whose block it records after
// unlocking. The provider's classification of err decides the scope.
type failedPlacement struct {
	pod    *corev1.Pod
	claim  string
	region string
	err    error
}

func ptrNow(t metav1.Time) *metav1.Time { return &t }

// Tracks reports whether this virtual node is the one running the Pod. The kubelet API
// has one listener for every provider and its routes carry no node name, so this is how a
// request finds its handler; see kubelet.go.
func (h *Handler) Tracks(namespace, podName string) bool {
	h.mu.Lock()
	defer h.mu.Unlock()
	_, ok := h.tracked[key(namespace, podName)]
	return ok
}

// instanceFor returns the external instance backing a Pod, for the kubelet routes that
// need one. Both failures are NotFound, since both mean "there is nothing to read or run
// against": the Pod is not tracked here, or it is but Provision has not returned an id
// yet.
func (h *Handler) instanceFor(namespace, podName string) (string, error) {
	h.mu.Lock()
	tp, tracked := h.tracked[key(namespace, podName)]
	var instance string
	if tracked {
		instance = tp.instance
	}
	h.mu.Unlock()

	if !tracked {
		return "", errdefs.NotFoundf("pod %q is not known to virtual node %q",
			key(namespace, podName), NodeName(h.prov.Name()))
	}
	if instance == "" {
		return "", errdefs.NotFoundf("pod %q has no external instance yet", key(namespace, podName))
	}
	return instance, nil
}

// GetContainerLogs serves `kubectl logs` for a Pod on this virtual node (kubelet.go
// carries the endpoint). Three things must line up, each failing as NotFound: the Pod is
// TRACKED here, it has an instance id (one still inside Provision has nothing to read),
// and the provider implements provider.LogStreamer (logs are optional).
//
// containerName is IGNORED: a Nebula Pod is one external instance with one console, so
// there is no per-container stream to select.
func (h *Handler) GetContainerLogs(
	ctx context.Context, namespace, podName, containerName string, opts vkapi.ContainerLogOpts,
) (io.ReadCloser, error) {
	streamer, ok := h.prov.(provider.LogStreamer)
	if !ok {
		return nil, errdefs.NotFoundf("provider %q does not support container logs", h.prov.Name())
	}

	instance, err := h.instanceFor(namespace, podName)
	if err != nil {
		return nil, err
	}

	logf.FromContext(ctx).WithName("vnode-logs").V(1).Info("streaming container logs",
		"provider", h.prov.Name(), "pod", key(namespace, podName), "container", containerName,
		"instanceID", instance, "follow", opts.Follow, "tail", opts.Tail)

	// The provider stream is option-free by contract; kubeletLogStream applies the
	// kubelet's options and owns teardown. ctx is passed so a disconnected client releases
	// the stream.
	src, err := streamer.Logs(ctx, instance)
	if err != nil {
		return nil, fmt.Errorf("stream logs for instance %s: %w", instance, err)
	}
	return kubeletLogStream(ctx, src, opts), nil
}

// RunInContainer serves `kubectl exec` for a Pod on this virtual node: it starts cmd in
// the external instance and hands the streams to runExec, which owns the pumping.
//
// Same three preconditions as logs, each a NotFound: the Pod is tracked here, it has an
// instance, and the provider implements provider.Executor (exec is optional — a backend
// with no way into the box simply cannot serve it).
//
// containerName is IGNORED, as for logs: a Nebula Pod is one external instance, so there
// is no second container to pick.
func (h *Handler) RunInContainer(
	ctx context.Context, namespace, podName, containerName string, cmd []string, attach vkapi.AttachIO,
) error {
	executor, ok := h.prov.(provider.Executor)
	if !ok {
		return errdefs.NotFoundf("provider %q does not support exec", h.prov.Name())
	}
	if len(cmd) == 0 {
		return errdefs.InvalidInput("exec: no command given")
	}

	instance, err := h.instanceFor(namespace, podName)
	if err != nil {
		return err
	}

	logf.FromContext(ctx).WithName("vnode-exec").V(1).Info("running command in instance",
		"provider", h.prov.Name(), "pod", key(namespace, podName), "container", containerName,
		"instanceID", instance, "command", cmd, "tty", attach.TTY())

	// Starting is bounded, running is not: a provider may wait for the instance to be
	// ready (Modal polls for a task id for five minutes), and a client staring at a blank
	// terminal that long is worse than being told the box is not ready. Only the start is
	// capped — the command itself runs under ctx, for as long as the client stays.
	startCtx, cancelStart := context.WithTimeout(ctx, execStartTimeout)
	defer cancelStart()

	proc, err := executor.Exec(startCtx, instance, cmd, provider.ExecOptions{TTY: attach.TTY()})
	if err != nil {
		return fmt.Errorf("start command in instance %s: %w", instance, err)
	}
	return runExec(ctx, proc, attach)
}

// --- Unused nodeutil.Provider surface --------------------------------------
//
// Attach/stats/port-forward are out of scope: beyond logs and exec, Nebula does not proxy
// a workload's console. These satisfy the nodeutil.Provider interface and return NotFound
// so the VK core reports them cleanly rather than panicking.

func (h *Handler) AttachToContainer(context.Context, string, string, string, vkapi.AttachIO) error {
	return errdefs.NotFound("attach is not supported by the Nebula virtual node")
}

func (h *Handler) GetStatsSummary(context.Context) (*statsv1alpha1.Summary, error) {
	return nil, errdefs.NotFound("stats are not supported by the Nebula virtual node")
}

func (h *Handler) GetMetricsResource(context.Context) ([]*dto.MetricFamily, error) {
	return nil, errdefs.NotFound("resource metrics are not supported by the Nebula virtual node")
}

func (h *Handler) PortForward(context.Context, string, string, int32, io.ReadWriteCloser) error {
	return errdefs.NotFound("port-forward is not supported by the Nebula virtual node")
}
