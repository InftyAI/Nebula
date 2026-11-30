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

package kubernetes

import (
	"context"
	"io"
	"maps"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	kubefake "k8s.io/client-go/kubernetes/fake"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/InftyAI/Nebula/pkg/provider"
)

// realPodIn is a real pod as Provision leaves it in a target cluster: Nebula's labels and its one
// container.
func realPodIn(phase corev1.PodPhase, owned bool) *corev1.Pod {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "org-1-work-1", Namespace: "org-1"},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "main"}}},
		Status:     corev1.PodStatus{Phase: phase},
	}
	if owned {
		pod.Labels = maps.Clone(ownerLabels())
	}
	return pod
}

const eun1Instance = "eu-north-1:org-1:org-1-work-1"

// fakeExecutor stands in for the remote-command stream: it records what it was asked for,
// writes fixed output, and ends with err. block makes it connect (read stdin, as the real one does
// once its connection is up) and then run until cancelled; stall makes it never connect at all.
type fakeExecutor struct {
	opts  *corev1.PodExecOptions
	block bool
	stall bool
	// quickExit, when set, ends at once with that exit code, touching no stream: a command that
	// ran and exited before Exec looked.
	quickExit int
	err       error
}

func (f *fakeExecutor) Stream(remotecommand.StreamOptions) error { return nil }

func (f *fakeExecutor) StreamWithContext(ctx context.Context, so remotecommand.StreamOptions) error {
	if f.stall {
		<-ctx.Done()
		return ctx.Err()
	}
	if f.quickExit != 0 {
		return utilexec.CodeExitError{Err: io.EOF, Code: f.quickExit}
	}
	if f.block {
		go func() { _, _ = io.Copy(io.Discard, so.Stdin) }()
		<-ctx.Done()
		return ctx.Err()
	}
	in, _ := io.ReadAll(so.Stdin)
	_, _ = io.WriteString(so.Stdout, "out:"+string(in))
	if so.Stderr != nil {
		_, _ = io.WriteString(so.Stderr, "err")
	}
	return f.err
}

func execProvider(t *testing.T, pod *corev1.Pod, ex *fakeExecutor) *Provider {
	t.Helper()
	return newTestProvider(map[string]clusterClients{"eks-eun1": {
		kube: kubefake.NewClientset(pod),
		execute: func(_, _ string, opts *corev1.PodExecOptions) (remotecommand.Executor, error) {
			ex.opts = opts
			return ex, nil
		},
	}})
}

func TestLogs_StreamsTheRealPod(t *testing.T) {
	p := execProvider(t, realPodIn(corev1.PodRunning, true), &fakeExecutor{})
	rc, err := p.Logs(context.Background(), eun1Instance)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rc.Close() }()
	if b, _ := io.ReadAll(rc); string(b) != "fake logs" { // the fake clientset's log body
		t.Errorf("logs = %q", b)
	}
}

// The id names a pod in a cluster, and exec runs commands in what it names: a pod Nebula did not
// create, one that is gone, or a region with no cluster is refused rather than reached.
func TestLogsAndExec_RefuseWhatIsNotNebulas(t *testing.T) {
	for name, tc := range map[string]struct {
		pod *corev1.Pod
		id  string
	}{
		"not Nebula's": {realPodIn(corev1.PodRunning, false), eun1Instance},
		"gone":         {&corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "other", Namespace: "org-1"}}, eun1Instance},
		"no cluster":   {realPodIn(corev1.PodRunning, true), "ap-south-1:org-1:org-1-work-1"},
		"malformed id": {realPodIn(corev1.PodRunning, true), "org-1-work-1"},
	} {
		t.Run(name, func(t *testing.T) {
			p := execProvider(t, tc.pod, &fakeExecutor{})
			if _, err := p.Logs(context.Background(), tc.id); err == nil {
				t.Error("Logs succeeded")
			}
			if _, err := p.Exec(context.Background(), tc.id, []string{"sh"}, provider.ExecOptions{}); err == nil {
				t.Error("Exec succeeded")
			}
		})
	}
}

// Exec runs in the pod's container, passes stdin through, keeps stderr apart, and reports the
// command's non-zero exit as its code, not as a failure.
func TestExec_RunsInThePodsContainer(t *testing.T) {
	ex := &fakeExecutor{err: utilexec.CodeExitError{Err: io.EOF, Code: 3}}
	p := execProvider(t, realPodIn(corev1.PodRunning, true), ex)
	proc, err := p.Exec(context.Background(), eun1Instance, []string{"sh", "-c", "cat"}, provider.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proc.Close() }()
	if ex.opts == nil || ex.opts.Container != "main" || strings.Join(ex.opts.Command, " ") != "sh -c cat" || ex.opts.TTY {
		t.Fatalf("exec options %+v", ex.opts)
	}
	_, _ = io.WriteString(proc.Stdin(), "hi")
	_ = proc.Stdin().Close()
	// Both streams at once, as pkg/vnode/exec.go reads them: the pipes are unbuffered, so reading
	// one to its end first would leave the command parked on a write to the other.
	errc := make(chan []byte)
	go func() { b, _ := io.ReadAll(proc.Stderr()); errc <- b }()
	out, _ := io.ReadAll(proc.Stdout())
	errOut := <-errc
	code, err := proc.Wait(context.Background())
	if string(out) != "out:hi" || string(errOut) != "err" || code != 3 || err != nil {
		t.Errorf("stdout %q, stderr %q, code %d, err %v", out, errOut, code, err)
	}
}

// Under a TTY one terminal carries both streams, so there is no stderr to read.
func TestExec_TTYHasNoStderr(t *testing.T) {
	ex := &fakeExecutor{}
	p := execProvider(t, realPodIn(corev1.PodRunning, true), ex)
	proc, err := p.Exec(context.Background(), eun1Instance, []string{"sh"}, provider.ExecOptions{TTY: true})
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proc.Close() }()
	if proc.Stderr() != nil || !ex.opts.TTY || ex.opts.Stderr {
		t.Errorf("stderr %v, options %+v", proc.Stderr(), ex.opts)
	}
}

// A pod that is not running cannot take a command, and the executor would only say so once the
// command ended: Exec refuses it up front.
func TestExec_RefusesAPodNotRunning(t *testing.T) {
	p := execProvider(t, realPodIn(corev1.PodPending, true), &fakeExecutor{})
	if _, err := p.Exec(context.Background(), eun1Instance, []string{"sh"}, provider.ExecOptions{}); err == nil {
		t.Fatal("Exec into a Pending pod succeeded")
	}
}

// Close must end a stream nobody is reading, or a disconnected client leaves it running.
func TestExec_CloseEndsAStreamNobodyReads(t *testing.T) {
	p := execProvider(t, realPodIn(corev1.PodRunning, true), &fakeExecutor{block: true})
	proc, err := p.Exec(context.Background(), eun1Instance, []string{"sleep", "1d"}, provider.ExecOptions{})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { _ = proc.Close(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Close did not return")
	}
}

// Connecting is bounded by the start context: an exec whose upgrade never completes fails within
// that budget instead of leaving kubectl at a blank terminal.
func TestExec_StartBudgetBoundsConnecting(t *testing.T) {
	p := execProvider(t, realPodIn(corev1.PodRunning, true), &fakeExecutor{stall: true})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := p.Exec(ctx, eun1Instance, []string{"sh"}, provider.ExecOptions{})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("Exec over a connection that never came up succeeded")
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Exec outlived its start budget")
	}
}

// Once connected the stream is the command's: it keeps running after the start budget ends, as a
// shell must, until Close.
func TestExec_ShellOutlivesTheStartBudget(t *testing.T) {
	p := execProvider(t, realPodIn(corev1.PodRunning, true), &fakeExecutor{block: true})
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	proc, err := p.Exec(ctx, eun1Instance, []string{"sh"}, provider.ExecOptions{})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = proc.Close() }()
	time.Sleep(100 * time.Millisecond) // well past the start budget
	waitCtx, waitCancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer waitCancel()
	if _, err := proc.Wait(waitCtx); err == nil {
		t.Fatal("the stream ended with the start budget")
	}
}

// A quick, silent command can finish before Exec returns: its non-zero exit is still the
// command's answer, reported by Wait, not a failure to start.
func TestExec_SilentQuickExitReachesWait(t *testing.T) {
	ex := &fakeExecutor{quickExit: 3}
	p := execProvider(t, realPodIn(corev1.PodRunning, true), ex)
	proc, err := p.Exec(context.Background(), eun1Instance, []string{"sh", "-c", "exit 3"}, provider.ExecOptions{})
	if err != nil {
		t.Fatalf("Exec failed on a command that ran: %v", err)
	}
	defer func() { _ = proc.Close() }()
	if code, err := proc.Wait(context.Background()); code != 3 || err != nil {
		t.Errorf("code %d, err %v; want 3", code, err)
	}
}
