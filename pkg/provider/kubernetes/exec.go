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
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/httpstream"
	k8s "k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/remotecommand"
	utilexec "k8s.io/client-go/util/exec"

	"github.com/InftyAI/Nebula/pkg/provider"
)

var (
	_ provider.LogStreamer = (*Provider)(nil)
	_ provider.Executor    = (*Provider)(nil)
)

// podExecutor opens the remote-command stream for one command in a real pod: the target API
// server's pods/exec, which it proxies to the node's kubelet.
type podExecutor func(namespace, pod string, opts *corev1.PodExecOptions) (remotecommand.Executor, error)

// newPodExecutor tries WebSocket first and falls back to SPDY, as kubectl does: an older API
// server, or a proxy in the way, may refuse the upgrade to one but not the other.
func newPodExecutor(cfg *rest.Config, kube k8s.Interface) podExecutor {
	return func(namespace, pod string, opts *corev1.PodExecOptions) (remotecommand.Executor, error) {
		u := kube.CoreV1().RESTClient().Post().Resource("pods").Namespace(namespace).Name(pod).
			SubResource("exec").VersionedParams(opts, scheme.ParameterCodec).URL()
		ws, err := remotecommand.NewWebSocketExecutor(cfg, http.MethodGet, u.String())
		if err != nil {
			return nil, err
		}
		spdy, err := remotecommand.NewSPDYExecutor(cfg, http.MethodPost, u)
		if err != nil {
			return nil, err
		}
		return remotecommand.NewFallbackExecutor(ws, spdy, func(err error) bool {
			return httpstream.IsUpgradeFailure(err) || httpstream.IsHTTPSProxyError(err)
		})
	}
}

// Logs implements provider.LogStreamer: the real pod's log in its cluster, followed from the
// first line. pkg/vnode applies every kubectl option on top, so none is passed here.
func (p *Provider) Logs(ctx context.Context, instanceID string) (io.ReadCloser, error) {
	cl, pod, err := p.realPod(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	logs := cl.clients.stream
	if logs == nil {
		logs = cl.clients.kube
	}
	rc, err := logs.CoreV1().Pods(pod.Namespace).GetLogs(pod.Name,
		&corev1.PodLogOptions{Container: container(pod), Follow: true}).Stream(ctx)
	if err != nil {
		return nil, fmt.Errorf("kubernetes: logs of pod %s/%s in cluster %q: %w",
			pod.Namespace, pod.Name, cl.cfg.Name, classifyAPI(err))
	}
	return rc, nil
}

// Exec implements provider.Executor, through the real pod's cluster. ctx bounds connecting, and
// only that: the stream then runs on a context of its own that Close cancels, so a shell outlives
// it (see startProcess). The pod is checked to be running first, so an exec into one that cannot
// take a command fails at once rather than as a stalled connection.
func (p *Provider) Exec(
	ctx context.Context, instanceID string, cmd []string, opts provider.ExecOptions,
) (provider.Process, error) {
	cl, pod, err := p.realPod(ctx, instanceID)
	if err != nil {
		return nil, err
	}
	if pod.Status.Phase != corev1.PodRunning {
		return nil, fmt.Errorf("kubernetes: pod %s/%s in cluster %q is %s, not running",
			pod.Namespace, pod.Name, cl.cfg.Name, pod.Status.Phase)
	}
	if cl.clients.execute == nil {
		return nil, fmt.Errorf("kubernetes: cluster %q cannot exec", cl.cfg.Name)
	}
	ex, err := cl.clients.execute(pod.Namespace, pod.Name, &corev1.PodExecOptions{
		Container: container(pod), Command: cmd, Stdin: true, Stdout: true, Stderr: !opts.TTY, TTY: opts.TTY,
	})
	if err != nil {
		return nil, fmt.Errorf("kubernetes: exec in pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	proc, err := startProcess(ctx, ex, opts.TTY)
	if err != nil {
		return nil, fmt.Errorf("kubernetes: exec in pod %s/%s: %w", pod.Namespace, pod.Name, err)
	}
	return proc, nil
}

// realPod reads the pod behind instanceID, refusing one Nebula did not create: the id names any
// pod in the cluster, and exec runs commands in what it names.
func (p *Provider) realPod(ctx context.Context, instanceID string) (cluster, *corev1.Pod, error) {
	cl, ns, name, err := p.locate(instanceID)
	if err != nil {
		return cluster{}, nil, err
	}
	pod, err := cl.clients.kube.CoreV1().Pods(ns).Get(ctx, name, metav1.GetOptions{})
	if err != nil {
		return cluster{}, nil, fmt.Errorf("kubernetes: get pod %s/%s in cluster %q: %w",
			ns, name, cl.cfg.Name, classifyAPI(err))
	}
	if !ownedByUs(pod) {
		return cluster{}, nil, fmt.Errorf("kubernetes: pod %s/%s in cluster %q is not Nebula's", ns, name, cl.cfg.Name)
	}
	return cl, pod, nil
}

// container is the real pod's one container: a Nebula Pod runs exactly one.
func container(pod *corev1.Pod) string {
	if len(pod.Spec.Containers) == 0 {
		return ""
	}
	return pod.Spec.Containers[0].Name
}

// process is one remote command, its streams joined to the executor's through pipes.
type process struct {
	stdin          *io.PipeWriter
	stdout, stderr *io.PipeReader
	done           chan struct{}
	err            error
	cancel         context.CancelFunc
}

// startProcess opens the stream and returns once it is connected, or fails within ctx. The
// executor has no "connected" callback, but it first reads the command's stdin, or writes its
// output, only once the connection is up, so the first of those marks it. The stream itself runs
// on a context ctx does not cancel: a shell must outlive the start budget.
func startProcess(ctx context.Context, ex remotecommand.Executor, tty bool) (*process, error) {
	streamCtx, cancel := context.WithCancel(context.Background())
	inR, inW := io.Pipe()
	outR, outW := io.Pipe()
	p := &process{stdin: inW, stdout: outR, done: make(chan struct{}), cancel: cancel}
	up := &connected{ch: make(chan struct{})}
	so := remotecommand.StreamOptions{Stdin: up.reader(inR), Stdout: up.writer(outW), Tty: tty}
	var errW *io.PipeWriter
	if !tty {
		var errR *io.PipeReader
		errR, errW = io.Pipe()
		p.stderr = errR
		so.Stderr = up.writer(errW)
	}
	go func() {
		p.err = ex.StreamWithContext(streamCtx, so)
		// EOF on the output tells the caller the command is done; Wait then has the result.
		_ = outW.Close()
		if errW != nil {
			_ = errW.Close()
		}
		_ = inR.Close()
		close(p.done)
	}()
	select {
	case <-up.ch:
		return p, nil
	case <-p.done:
		// It may have connected and run already, a quick silent command (`sh -c 'exit 3'`) beating
		// this select, and then Wait reports its result. Only an end with no command behind it
		// is a failure to start.
		var exit utilexec.CodeExitError
		select {
		case <-up.ch:
			return p, nil
		default:
		}
		if p.err == nil || errors.As(p.err, &exit) {
			return p, nil
		}
		return nil, p.err
	case <-ctx.Done():
		_ = p.Close()
		return nil, fmt.Errorf("connect: %w", ctx.Err())
	}
}

// connected closes ch the first time the executor touches a stream, which it does only once the
// connection is up.
type connected struct {
	once sync.Once
	ch   chan struct{}
}

func (c *connected) mark() { c.once.Do(func() { close(c.ch) }) }

func (c *connected) reader(r io.Reader) io.Reader { return markingReader{r, c} }
func (c *connected) writer(w io.Writer) io.Writer { return markingWriter{w, c} }

type markingReader struct {
	r io.Reader
	c *connected
}

func (m markingReader) Read(b []byte) (int, error) {
	m.c.mark()
	return m.r.Read(b)
}

type markingWriter struct {
	w io.Writer
	c *connected
}

func (m markingWriter) Write(b []byte) (int, error) {
	m.c.mark()
	return m.w.Write(b)
}

func (p *process) Stdin() io.WriteCloser { return p.stdin }
func (p *process) Stdout() io.Reader     { return p.stdout }

func (p *process) Stderr() io.Reader {
	if p.stderr == nil {
		return nil // under a TTY one terminal carries both
	}
	return p.stderr
}

// Wait returns the command's exit code. The executor reports a non-zero one as an error;
// it is the command's answer, not a failure.
func (p *process) Wait(ctx context.Context) (int, error) {
	select {
	case <-ctx.Done():
		return 0, ctx.Err()
	case <-p.done:
	}
	if p.err == nil {
		return 0, nil
	}
	var exit utilexec.CodeExitError
	if errors.As(p.err, &exit) {
		return exit.Code, nil
	}
	return 0, p.err
}

// Close ends the stream and waits for it to stop. The read ends close too: a caller that stopped
// reading would otherwise leave the executor parked on a write, and Close waiting on it.
func (p *process) Close() error {
	p.cancel()
	_ = p.stdin.Close()
	_ = p.stdout.Close()
	if p.stderr != nil {
		_ = p.stderr.Close()
	}
	<-p.done
	return nil
}
