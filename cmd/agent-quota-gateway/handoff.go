package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/config"
	"github.com/shukebeta/agent-quota-gateway/internal/configfile"
	"github.com/shukebeta/agent-quota-gateway/internal/persist"
)

// SIGHUP handoff (issue #431): the running process ("old") passes its listening
// socket to a process started from the binary now on disk ("new"), then
// finishes its own open requests, so an upgrade cuts no stream and refuses no
// connection. In order:
//
//  1. old closes the admin gate and stops both file writers, which saves any
//     pending change.
//  2. old starts new with the listener and two pipes. New loads config and
//     state, then reports ready.
//  3. old sends new's PID to the service manager, then commits.
//  4. new starts serving and writing; old stops accepting and drains.
//
// Until the commit, new has accepted nothing and written nothing, so any
// failure is undone by killing it and restarting the writers.

// Limits. Strings, so that tests can shorten them with -ldflags -X; they are
// deliberately not runtime settings.
var (
	// shutdownGrace is how long SIGTERM waits for open requests.
	shutdownGrace = "30s"
	// handoffLimit bounds a handoff up to the commit.
	handoffLimit = "30s"
	// handoffDrainLimit is how long old waits for open requests after it.
	handoffDrainLimit = "10m"
)

func mustDuration(s string) time.Duration {
	d, err := time.ParseDuration(s)
	if err != nil {
		panic(err)
	}
	return d
}

// handoffEnv marks a process started by a handoff. Its value is the config
// path of the old process, empty in env-only mode.
const handoffEnv = "AQG_HANDOFF"

// Descriptors of a process started by a handoff, in exec.Cmd.ExtraFiles order.
const (
	handoffListenerFD = 3 + iota
	handoffReadyFD
	handoffCommitFD
)

// adminGate refuses /_gateway writes while a handoff runs. A write accepted
// after the new process has read aqg.json would be acknowledged and then lost.
type adminGate struct {
	mu      sync.Mutex
	running int
	closed  bool
	idle    chan struct{} // set by close; closed once no write is running
}

func (g *adminGate) middleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isGatewayWrite(r) {
			if !g.enter() {
				w.Header().Set("Retry-After", "1")
				refuseWrite(w, http.StatusServiceUnavailable, "the gateway is handing over to a new process; try again")
				return
			}
			defer g.leave()
		}
		next.ServeHTTP(w, r)
	})
}

func (g *adminGate) enter() bool {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return false
	}
	g.running++
	return true
}

func (g *adminGate) leave() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.running--
	if g.closed && g.running == 0 {
		close(g.idle)
	}
}

// close refuses new writes, then waits for the running ones: each may still
// change the config and be acknowledged. The gate stays closed on error.
func (g *adminGate) close(ctx context.Context) error {
	g.mu.Lock()
	idle := make(chan struct{})
	g.closed, g.idle = true, idle
	if g.running == 0 {
		close(idle)
	}
	g.mu.Unlock()
	select {
	case <-idle:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("an admin write is still running: %w", context.Cause(ctx))
	}
}

func (g *adminGate) open() {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.closed = false
}

// fileWriters runs the state persister and the config writer.
type fileWriters struct {
	state  *persist.Persister
	config *configfile.Writer
	cancel context.CancelFunc
	wg     sync.WaitGroup
}

func (w *fileWriters) start() {
	ctx, cancel := context.WithCancel(context.Background())
	w.cancel = cancel
	w.wg.Add(2)
	go func() { defer w.wg.Done(); w.state.Run(ctx) }()
	// No-op in env-only mode (empty config path).
	go func() { defer w.wg.Done(); w.config.Run(ctx) }()
}

// stop saves pending changes and returns once neither writer can write again.
// A change that could not be saved stays pending for the next start.
func (w *fileWriters) stop() {
	w.cancel()
	w.wg.Wait()
}

// handoff is the old process's side.
type handoff struct {
	// exe is resolved at startup: once the binary has been replaced,
	// /proc/self/exe names the deleted file.
	exe          string
	notifySocket string
	configPath   string
	listener     net.Listener
	gate         *adminGate
	writers      *fileWriters
}

// begin runs a handoff up to the point where the service manager follows the
// new process; the caller must then commit. On error the new process is gone
// and this one is back to normal service.
func (h *handoff) begin(ctx context.Context) (_ *successor, err error) {
	limit := mustDuration(handoffLimit)
	ctx, cancel := context.WithTimeoutCause(ctx, limit, fmt.Errorf("timed out after %s", limit))
	defer cancel()

	// Connect before anything else. A service manager that cannot be told the
	// new PID would stop the whole service when this process exits.
	notify, err := net.DialUnix("unixgram", nil, &net.UnixAddr{Name: h.notifySocket, Net: "unixgram"})
	if err != nil {
		return nil, fmt.Errorf("NOTIFY_SOCKET: %w", err)
	}
	defer notify.Close()

	// Deferred calls run last to first: the writers are running again before
	// the gate lets a write through.
	defer func() {
		if err != nil {
			h.gate.open()
		}
	}()
	if err := h.gate.close(ctx); err != nil {
		return nil, err
	}
	// Only a pending change is written. Rewriting aqg.json regardless would
	// discard an edit the operator made by hand for the new process to load.
	h.writers.stop()
	defer func() {
		if err != nil {
			h.writers.start()
		}
	}()
	if h.writers.config.Unsaved() {
		return nil, fmt.Errorf("a config change could not be saved to %q", h.configPath)
	}

	next, err := h.startSuccessor()
	if err != nil {
		return nil, fmt.Errorf("start %q: %w", h.exe, err)
	}
	select {
	case <-next.ready:
	case <-next.exited:
		next.kill()
		return nil, fmt.Errorf("new process %d exited before it was ready: %v", next.pid(), next.cmd.ProcessState)
	case <-ctx.Done():
		next.kill()
		return nil, fmt.Errorf("new process %d was not ready: %w", next.pid(), context.Cause(ctx))
	}
	if _, err := fmt.Fprintf(notify, "MAINPID=%d", next.pid()); err != nil {
		next.kill()
		return nil, fmt.Errorf("NOTIFY_SOCKET: %w", err)
	}
	return next, nil
}

// successor is the new process as the old one sees it.
type successor struct {
	cmd        *exec.Cmd
	commitPipe *os.File
	ready      chan struct{} // closed when it reports ready
	handedOver chan struct{} // closed when it reports its own handoff
	exited     chan struct{} // closed once it has exited and been reaped
}

func (h *handoff) startSuccessor() (*successor, error) {
	listener, err := dupListener(h.listener)
	if err != nil {
		return nil, err
	}
	defer listener.Close()
	readyR, readyW, err := os.Pipe()
	if err != nil {
		return nil, err
	}
	defer readyW.Close()
	commitR, commitW, err := os.Pipe()
	if err != nil {
		readyR.Close()
		return nil, err
	}
	defer commitR.Close()

	cmd := exec.Command(h.exe)
	cmd.Args = os.Args
	cmd.Env = append(os.Environ(), handoffEnv+"="+h.configPath)
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	cmd.ExtraFiles = []*os.File{listener, readyW, commitR}
	if err := cmd.Start(); err != nil {
		readyR.Close()
		commitW.Close()
		return nil, err
	}

	s := &successor{
		cmd:        cmd,
		commitPipe: commitW,
		ready:      make(chan struct{}),
		handedOver: make(chan struct{}),
		exited:     make(chan struct{}),
	}
	go func() {
		defer readyR.Close()
		var b [1]byte
		for _, reported := range []chan struct{}{s.ready, s.handedOver} {
			if _, err := io.ReadFull(readyR, b[:]); err != nil {
				return
			}
			close(reported)
		}
	}()
	go func() {
		_ = cmd.Wait() // the result is in cmd.ProcessState
		close(s.exited)
	}()
	return s, nil
}

func (s *successor) pid() int { return s.cmd.Process.Pid }

// commit lets the new process start serving.
func (s *successor) commit() error {
	defer s.commitPipe.Close()
	_, err := s.commitPipe.Write([]byte{1})
	return err
}

func (s *successor) kill() {
	_ = s.cmd.Process.Kill()
	<-s.exited
	s.commitPipe.Close()
}

// drainAfterHandoff stops accepting and finishes the open requests.
//
// It fails at once if the new process exits, even with status 0, as it does
// after a SIGTERM sent to it alone. Nothing accepts connections then, and
// systemd does not notice the end of a main process that is not its own child
// while this one still runs: exiting is what makes it restart the service.
func drainAfterHandoff(ctx context.Context, srv *http.Server, next *successor) error {
	drainCtx, cancel := context.WithTimeout(context.Background(), mustDuration(handoffDrainLimit))
	defer cancel()
	drained := make(chan error, 1)
	go func() { drained <- srv.Shutdown(drainCtx) }()

	stopped, exited := ctx.Done(), next.exited
	var grace <-chan time.Time
	for {
		select {
		case err := <-drained:
			if err != nil {
				return fmt.Errorf("shutdown: %w", err)
			}
			return nil
		case <-stopped:
			// SIGTERM or SIGINT: from here on, as without a handoff.
			fmt.Fprintln(os.Stderr, "agent-quota-gateway shutting down")
			grace = time.After(mustDuration(shutdownGrace))
			stopped, exited = nil, nil
		case <-grace:
			return fmt.Errorf("shutdown: %w", context.DeadlineExceeded)
		case <-exited:
			exited = nil
			// Two exits are not deaths: it handed over in its turn, or the
			// service is being stopped and our own signal is still on its way.
			select {
			case <-next.handedOver:
			case <-ctx.Done():
			case <-time.After(100 * time.Millisecond):
				return fmt.Errorf("handoff: new process %d died: %v", next.pid(), next.cmd.ProcessState)
			}
		}
	}
}

// inheritedHandoff is the new process's side.
type inheritedHandoff struct {
	configPath string
	listener   *os.File
	ready      *os.File
	commit     *os.File
}

// inheritHandoff returns nil unless a handoff started this process.
func inheritHandoff() *inheritedHandoff {
	configPath, ok := os.LookupEnv(handoffEnv)
	if !ok {
		return nil
	}
	os.Unsetenv(handoffEnv)
	for _, fd := range []uintptr{handoffListenerFD, handoffReadyFD, handoffCommitFD} {
		closeOnExec(fd)
	}
	return &inheritedHandoff{
		configPath: configPath,
		listener:   os.NewFile(handoffListenerFD, "handoff listener"),
		ready:      os.NewFile(handoffReadyFD, "handoff ready pipe"),
		commit:     os.NewFile(handoffCommitFD, "handoff commit pipe"),
	}
}

// loadConfig replaces resolveConfigAndWarn, whose first-deploy bootstrap and
// legacy migration both write files. A missing file is an error here: falling
// back to the environment would drop every pool the old process serves.
func (i *inheritedHandoff) loadConfig(configFlag string, logOut io.Writer) (config.Config, *backend.Registry, string, error) {
	path := i.configPath
	if path == "" {
		var useFile bool
		if path, useFile = configfile.Resolve(configFlag); !useFile {
			return resolveConfigAndWarn(configFlag, logOut)
		}
	}
	cfg, reg, err := configfile.LoadFile(path)
	if err != nil {
		return config.Config{}, nil, "", err
	}
	warnIfPersistenceDisabled(path, cfg.StateFile, logOut)
	warnIfNoPools(reg, false, path, logOut)
	return cfg, reg, path, nil
}

// takeOver reports ready and returns the listener once the old process has
// committed. Connections that arrive meanwhile wait in the socket's backlog.
func (i *inheritedHandoff) takeOver(addr string) (net.Listener, error) {
	ln, err := i.listen(addr)
	if err != nil {
		return nil, fmt.Errorf("handoff: %w", err)
	}
	defer i.commit.Close()
	if _, err := i.ready.Write([]byte{1}); err != nil {
		ln.Close()
		return nil, fmt.Errorf("handoff: report ready: %w", err)
	}
	var b [1]byte
	if _, err := io.ReadFull(i.commit, b[:]); err != nil {
		ln.Close()
		return nil, errors.New("handoff: the old process went away before it committed")
	}
	return ln, nil
}

// listen returns the inherited listener if it is bound to addr. Otherwise the
// configured address has changed, and it binds the new one.
func (i *inheritedHandoff) listen(addr string) (net.Listener, error) {
	defer i.listener.Close()
	ln, err := net.FileListener(i.listener)
	if err != nil {
		return nil, err
	}
	want, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		ln.Close()
		return nil, err
	}
	if got, ok := ln.Addr().(*net.TCPAddr); ok && got.Port == want.Port && got.Zone == want.Zone && got.IP.Equal(want.IP) {
		return ln, nil
	}
	ln.Close()
	return net.Listen("tcp", addr)
}

// reportHandedOver tells the old process, if it is still draining, that this
// one has handed over in its turn, so that its exit is not taken for a death.
func (i *inheritedHandoff) reportHandedOver() {
	_, _ = i.ready.Write([]byte{1}) // fails if the old process has finished
}
