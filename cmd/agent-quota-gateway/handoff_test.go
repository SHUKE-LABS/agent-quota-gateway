//go:build unix

package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
)

// The limits the test binaries are built with. A stream held open for longer
// than testGrace proves that the drain is not the SIGTERM one.
const (
	testGrace        = time.Second
	testHandoffLimit = 5 * time.Second
)

// TestHandoff checks the SIGHUP handoff (issue #431) on the built binary: the
// socket, the signals and the exit codes only exist between real processes.
func TestHandoff(t *testing.T) {
	bins := t.TempDir()
	build := func(name, drain string) string {
		t.Helper()
		bin := filepath.Join(bins, name)
		args := []string{"build", "-ldflags", fmt.Sprintf(
			"-X main.version=%s -X main.shutdownGrace=%s -X main.handoffLimit=%s -X main.handoffDrainLimit=%s",
			name, testGrace, testHandoffLimit, drain), "-o", bin}
		// AQG_TEST_BUILD_FLAGS=-race runs these tests on a race-enabled gateway.
		args = append(args, strings.Fields(os.Getenv("AQG_TEST_BUILD_FLAGS"))...)
		if out, err := exec.Command("go", append(args, ".")...).CombinedOutput(); err != nil {
			t.Fatalf("build: %v\n%s", err, out)
		}
		return bin
	}
	oldBin, newBin := build("v-old", "30s"), build("v-new", "30s")
	shortDrainBin := build("v-short-drain", "300ms")

	run := func(name string, f func(t *testing.T)) {
		t.Run(name, func(t *testing.T) { t.Parallel(); f(t) })
	}

	run("cuts no stream and refuses no connection", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		stream := g.openStream()
		g.install(newBin)
		clients := g.connectEvery(50 * time.Millisecond)

		g.signal(syscall.SIGHUP)
		newPID := g.waitMainPID()
		if newPID == g.cmd.Process.Pid {
			t.Fatalf("MAINPID is the old process %d", newPID)
		}
		g.waitVersion("v-new")
		time.Sleep(testGrace + 500*time.Millisecond)
		g.assertRunning()
		stream.finish()
		g.waitExit(0)
		time.Sleep(200 * time.Millisecond)

		if n, errs := clients(); len(errs) > 0 {
			t.Errorf("%d of %d connections failed, first: %v", len(errs), n, errs[0])
		}
		g.waitVersion("v-new")
	})

	run("loses no acknowledged change and leaves the files to one process", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		// Control: an observation normally reaches the state file.
		g.get("/v1/observe?utilization=0.1111")
		g.waitFor("the first observation in the state file", func() bool { return strings.Contains(g.read(g.state), "0.1111") })

		stream := g.openStream()
		late := g.openRequest("/v1/late?utilization=0.2222")
		idle, err := net.Dial("tcp", g.addr)
		if err != nil {
			t.Fatal(err)
		}
		defer idle.Close()
		g.install(newBin)

		g.mustCreatePool("just-before")
		g.signal(syscall.SIGHUP)
		g.waitMainPID()
		g.waitLog("finishing open requests")
		g.waitVersion("v-new")
		if !strings.Contains(g.read(g.config), "just-before") {
			t.Error("aqg.json lacks the change acknowledged before SIGHUP")
		}
		if !strings.Contains(g.get("/_gateway/config"), "just-before") {
			t.Error("the new process lacks the change acknowledged before SIGHUP")
		}
		config := g.read(g.config)

		// The old process still answers on a connection it accepted earlier.
		const body = `{"name":"too-late"}`
		fmt.Fprintf(idle, "POST /_gateway/pool HTTP/1.1\r\nHost: x\r\nContent-Length: %d\r\n\r\n%s", len(body), body)
		resp, err := http.ReadResponse(bufio.NewReader(idle), nil)
		if err != nil {
			t.Fatalf("admin write on the old process: %v", err)
		}
		assertRefusedForHandoff(t, resp)

		// Longer than the writers' debounce, while the old process still runs.
		late.finish()
		time.Sleep(600 * time.Millisecond)
		g.assertRunning()
		stream.finish()
		g.waitExit(0)
		if strings.Contains(g.read(g.state), "0.2222") {
			t.Error("the old process wrote the state file after the handoff")
		}
		if got := g.read(g.config); got != config {
			t.Errorf("aqg.json changed after the handoff:\n%s", got)
		}
	})

	run("refuses admin writes until the new process is ready", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		release := g.installHeld(newBin)
		stream := g.openStream()
		g.signal(syscall.SIGHUP)
		g.waitStarts(1)

		resp := g.createPool("during", nil)
		assertRefusedForHandoff(t, resp)
		resp = g.createPool("during", http.Header{"Origin": {"http://elsewhere.example"}})
		if resp.StatusCode != http.StatusForbidden {
			t.Errorf("cross-origin write: status %d, want 403", resp.StatusCode)
		}
		g.waitVersion("v-old")
		g.signal(syscall.SIGHUP) // ignored
		if pid, ok := g.readMainPID(300 * time.Millisecond); ok {
			t.Fatalf("MAINPID=%d sent before the new process was ready", pid)
		}

		release()
		g.waitMainPID()
		g.waitLog("finishing open requests")
		g.signal(syscall.SIGHUP) // ignored during the drain too
		time.Sleep(300 * time.Millisecond)
		g.waitStarts(1)
		g.waitVersion("v-new")
		g.mustCreatePool("after")
		stream.finish()
		g.waitExit(0)
	})

	run("loads a config edited by hand", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		oldAddr, newAddr := g.addr, freeAddr(t)
		edited := strings.ReplaceAll(g.read(g.config), oldAddr, newAddr)
		edited = strings.Replace(edited, `"pools":{`, `"pools":{"by-hand":{"members":{}},`, 1)
		g.write(g.config, edited)
		g.signal(syscall.SIGHUP)
		g.waitMainPID()
		g.waitExit(0)

		g.addr = newAddr
		g.waitVersion("v-new")
		if !strings.Contains(g.get("/_gateway/config"), "by-hand") {
			t.Error("the new process did not load the edit")
		}
		if got := g.read(g.config); got != edited {
			t.Errorf("the edit was overwritten:\n%s", got)
		}
		if conn, err := net.Dial("tcp", oldAddr); err == nil {
			conn.Close()
			t.Error("the old address is still open")
		}
	})

	// assertServing checks that a failed handoff left the old process as it was.
	assertServing := func(t *testing.T, g *gateway) {
		t.Helper()
		g.assertRunning()
		if pid, ok := g.readMainPID(50 * time.Millisecond); ok {
			t.Errorf("MAINPID=%d sent for a failed handoff", pid)
		}
		g.waitVersion("v-old")
		g.mustCreatePool("after-failure")
		g.waitFor("the change in aqg.json", func() bool { return strings.Contains(g.read(g.config), "after-failure") })
	}

	run("survives a binary that exits at once", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.installScript("exit 3")
		g.signal(syscall.SIGHUP)
		g.waitLog("exited before it was ready: exit status 3")
		assertServing(t, g)

		// The next attempt works.
		g.install(newBin)
		g.signal(syscall.SIGHUP)
		g.waitMainPID()
		g.waitExit(0)
		g.waitVersion("v-new")
	})

	run("survives a binary that never becomes ready", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.installHeld(newBin)
		g.signal(syscall.SIGHUP)
		pid := g.waitStarts(1)
		g.waitLog("was not ready: timed out after " + testHandoffLimit.String())
		assertServing(t, g)
		assertGone(t, pid)
	})

	run("fails if aqg.json is missing or invalid", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		if err := os.Remove(g.config); err != nil {
			t.Fatal(err)
		}
		g.signal(syscall.SIGHUP)
		g.waitLog("handoff failed")
		if _, err := os.Stat(g.config); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("aqg.json was recreated (stat: %v)", err)
		}

		const invalid = "{not json"
		g.write(g.config, invalid)
		g.signal(syscall.SIGHUP)
		g.waitFor("the second failure", func() bool { return strings.Count(g.read(g.log), "handoff failed") == 2 })
		if got := g.read(g.config); got != invalid {
			t.Errorf("aqg.json was rewritten:\n%s", got)
		}
		assertServing(t, g)
	})

	run("fails while a change cannot be saved, and saves it later", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		// A directory in the temp file's place fails the write.
		blocker := g.config + ".tmp"
		if err := os.Mkdir(blocker, 0o700); err != nil {
			t.Fatal(err)
		}
		g.mustCreatePool("unsaved")
		g.signal(syscall.SIGHUP)
		g.waitLog("a config change could not be saved")
		g.waitVersion("v-old")
		if err := os.Remove(blocker); err != nil {
			t.Fatal(err)
		}
		g.waitFor("the change in aqg.json", func() bool { return strings.Contains(g.read(g.config), "unsaved") })
		assertServing(t, g)
	})

	run("fails if the service manager cannot be told", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		release := g.installHeld(newBin)
		config, state := g.read(g.config), g.read(g.state)
		clients := g.connectEvery(20 * time.Millisecond)
		g.signal(syscall.SIGHUP)
		pid := g.waitStarts(1)
		g.notify.Close()
		release()
		g.waitLog("handoff failed, still serving: NOTIFY_SOCKET")
		if n, errs := clients(); len(errs) > 0 {
			t.Errorf("%d of %d connections failed, first: %v", len(errs), n, errs[0])
		}
		if strings.Contains(g.read(g.log), "agent-quota-gateway v-new listening") {
			t.Error("the new process served before the commit")
		}
		if g.read(g.config) != config || g.read(g.state) != state {
			t.Error("the new process wrote a file before the commit")
		}
		assertServing(t, g)
		assertGone(t, pid)
	})

	run("exits 1 if the new process dies during the drain", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		g.openStream()
		g.signal(syscall.SIGHUP)
		pid := g.waitMainPID()
		g.waitLog("finishing open requests")
		if err := syscall.Kill(pid, syscall.SIGKILL); err != nil {
			t.Fatal(err)
		}
		g.waitExit(1)
		g.waitLog("died: signal: killed")
	})

	run("keeps draining through a second upgrade", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		stream := g.openStream()
		g.signal(syscall.SIGHUP)
		second := g.waitMainPID()
		g.waitVersion("v-new")
		if err := syscall.Kill(second, syscall.SIGHUP); err != nil {
			t.Fatal(err)
		}
		third := g.waitMainPID()
		if third == second {
			t.Fatalf("second handoff reported the same PID %d", third)
		}
		g.waitFor("the second process to exit", func() bool { return syscall.Kill(second, 0) != nil })
		time.Sleep(300 * time.Millisecond)
		g.assertRunning()
		stream.finish()
		g.waitExit(0)
		g.waitVersion("v-new")
	})

	run("exits 1 at the drain limit", func(t *testing.T) {
		g := startGateway(t, shortDrainBin, true)
		g.install(newBin)
		g.openStream()
		g.signal(syscall.SIGHUP)
		g.waitMainPID()
		g.waitExit(1)
		g.waitVersion("v-new")
	})

	// systemd restarts the service only once the old process has ended too, so
	// a clean exit counts as a death: until then nothing accepts connections.
	run("exits 1 if only the new process is stopped during the drain", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.install(newBin)
		g.openStream()
		g.signal(syscall.SIGHUP)
		pid := g.waitMainPID()
		g.waitLog("finishing open requests")
		g.waitVersion("v-new")
		if err := syscall.Kill(pid, syscall.SIGTERM); err != nil {
			t.Fatal(err)
		}
		g.waitExit(1)
		g.waitLog("died: exit status 0")
	})

	for _, sig := range []syscall.Signal{syscall.SIGTERM, syscall.SIGINT} {
		run(sig.String()+" during the drain cuts requests after the grace period", func(t *testing.T) {
			g := startGateway(t, oldBin, true)
			g.install(newBin)
			g.openStream()
			g.signal(syscall.SIGHUP)
			g.waitMainPID()
			g.waitLog("finishing open requests")
			start := time.Now()
			g.signal(sig)
			g.waitExit(1)
			if d := time.Since(start); d < testGrace {
				t.Errorf("exited after %s, want the %s grace period", d, testGrace)
			}
		})

		// Stopping the service signals both processes.
		run(sig.String()+" to both processes during the drain", func(t *testing.T) {
			g := startGateway(t, oldBin, true)
			g.install(newBin)
			stream := g.openStream()
			g.signal(syscall.SIGHUP)
			pid := g.waitMainPID()
			g.waitLog("finishing open requests")
			g.waitVersion("v-new")
			if err := syscall.Kill(pid, sig); err != nil {
				t.Fatal(err)
			}
			g.signal(sig)
			g.waitFor("the new process to exit", func() bool { return syscall.Kill(pid, 0) != nil })
			time.Sleep(200 * time.Millisecond)
			g.assertRunning()
			stream.finish()
			g.waitExit(0)
		})
	}

	run("SIGTERM before the new process is ready", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.installHeld(newBin)
		g.signal(syscall.SIGHUP)
		pid := g.waitStarts(1)
		g.signal(syscall.SIGTERM)
		g.waitExit(0)
		assertGone(t, pid)
	})

	run("SIGTERM and SIGINT without a handoff", func(t *testing.T) {
		g := startGateway(t, oldBin, true)
		g.signal(syscall.SIGINT)
		g.waitExit(0)

		g = startGateway(t, oldBin, true)
		stream := g.openStream()
		g.signal(syscall.SIGTERM)
		stream.finish()
		g.waitExit(0)

		g = startGateway(t, oldBin, true)
		g.openStream()
		g.signal(syscall.SIGTERM)
		g.waitExit(1)
	})

	run("SIGHUP without NOTIFY_SOCKET ends the process", func(t *testing.T) {
		g := startGateway(t, oldBin, false)
		g.installHeld(newBin)
		g.signal(syscall.SIGHUP)
		g.waitExit(-1)
		if got := g.cmd.ProcessState.String(); got != "signal: hangup" {
			t.Errorf("process state %q, want death by SIGHUP", got)
		}
		time.Sleep(200 * time.Millisecond)
		if _, err := os.Stat(g.starts); !errors.Is(err, os.ErrNotExist) {
			t.Error("a new process was started")
		}
	})
}

// A write that is already running may still be acknowledged, so the handoff
// must wait for it before it saves the config.
func TestAdminGate_waitsForRunningWrites(t *testing.T) {
	g := &adminGate{}
	if !g.enter() {
		t.Fatal("an open gate refused a write")
	}
	short, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer cancel()
	if err := g.close(short); err == nil {
		t.Fatal("close returned while a write was running")
	}
	if g.enter() {
		t.Error("a closing gate accepted a write")
	}
	g.leave()
	if err := g.close(context.Background()); err != nil {
		t.Errorf("close with no write running: %v", err)
	}
	g.open()
	if !g.enter() {
		t.Error("a reopened gate refused a write")
	}
}

func assertRefusedForHandoff(t *testing.T, resp *http.Response) {
	t.Helper()
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") != "1" {
		t.Errorf("admin write: status %d, Retry-After %q; want 503 and 1", resp.StatusCode, resp.Header.Get("Retry-After"))
	}
}

func assertGone(t *testing.T, pid int) {
	t.Helper()
	if err := syscall.Kill(pid, 0); !errors.Is(err, syscall.ESRCH) {
		t.Errorf("process %d still exists (kill: %v)", pid, err)
	}
}

var portsTried atomic.Int32

// freeAddr picks a port below the range the kernel takes outgoing connections'
// ports from. One from ":0" could be reused by any of the parallel tests'
// connections before the gateway binds it.
func freeAddr(t *testing.T) string {
	t.Helper()
	const first, count = 20000, 12000
	for range count {
		port := first + (os.Getpid()*97+int(portsTried.Add(1)))%count
		addr := fmt.Sprintf("127.0.0.1:%d", port)
		if ln, err := net.Listen("tcp", addr); err == nil {
			ln.Close()
			return addr
		}
	}
	t.Fatal("no free port")
	return ""
}

// gateway is a running binary with its own files, upstream and, optionally,
// service manager socket.
type gateway struct {
	t      *testing.T
	cmd    *exec.Cmd
	exited chan struct{}
	notify *net.UnixConn
	addr   string

	bin, config, state, log string
	starts, held            string // see installHeld

	upstream *httptest.Server
	release  sync.Map // request path and query -> chan struct{}
}

func startGateway(t *testing.T, bin string, notify bool) *gateway {
	t.Helper()
	// Not t.TempDir: its path can exceed the 104-byte limit of a unix socket.
	dir, err := os.MkdirTemp("", "aqg")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { os.RemoveAll(dir) })
	g := &gateway{
		t: t, addr: freeAddr(t), exited: make(chan struct{}),
		bin: filepath.Join(dir, "gateway"), config: filepath.Join(dir, "aqg.json"),
		state: filepath.Join(dir, "state.json"), log: filepath.Join(dir, "log"),
		starts: filepath.Join(dir, "starts"), held: filepath.Join(dir, "release"),
	}
	g.upstream = httptest.NewServer(http.HandlerFunc(g.serveUpstream))
	t.Cleanup(g.upstream.Close)
	// Runs before upstream.Close, which waits for the handlers.
	t.Cleanup(func() {
		g.release.Range(func(_, ch any) bool { closeOnce(ch.(chan struct{})); return true })
	})

	g.write(g.config, fmt.Sprintf(`{"base_url":%q,"listen_addr":%q,"state_file":%q,"pools":{"auto":{"members":{"a":{"credential":"sk-ant-oat-test"}}}}}`,
		g.upstream.URL, g.addr, g.state))
	g.write(g.state, `{}`)
	g.install(bin)

	g.cmd = exec.Command(g.bin, "-config", g.config)
	for _, kv := range os.Environ() {
		if name, _, _ := strings.Cut(kv, "="); !strings.HasPrefix(name, "AQG_") && name != "NOTIFY_SOCKET" {
			g.cmd.Env = append(g.cmd.Env, kv)
		}
	}
	if notify {
		sock := filepath.Join(dir, "notify")
		g.notify, err = net.ListenUnixgram("unixgram", &net.UnixAddr{Name: sock, Net: "unixgram"})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { g.notify.Close() })
		g.cmd.Env = append(g.cmd.Env, "NOTIFY_SOCKET="+sock)
	}
	// A file, not a buffer: Wait would otherwise also wait for the new process,
	// which inherits it.
	logFile, err := os.Create(g.log)
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	g.cmd.Stderr = logFile
	if err := g.cmd.Start(); err != nil {
		t.Fatal(err)
	}
	go func() { _ = g.cmd.Wait(); close(g.exited) }()
	t.Cleanup(func() {
		_ = g.cmd.Process.Kill()
		<-g.exited
		if t.Failed() {
			t.Logf("gateway log:\n%s", g.read(g.log))
		}
	})
	g.waitLog("listening on")
	return g
}

func closeOnce(ch chan struct{}) {
	select {
	case <-ch:
	default:
		close(ch)
	}
}

// serveUpstream answers /v1/observe at once. /v1/stream sends its headers and one
// event, and /v1/late nothing, until the test releases the request.
func (g *gateway) serveUpstream(w http.ResponseWriter, r *http.Request) {
	ch, _ := g.release.Load(r.URL.RequestURI())
	if r.URL.Path == "/v1/stream" {
		io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()
	}
	if ch != nil {
		<-ch.(chan struct{})
	}
	if u := r.URL.Query().Get("utilization"); u != "" {
		w.Header().Set("anthropic-ratelimit-unified-5h-utilization", u)
		w.Header().Set("anthropic-ratelimit-unified-5h-status", "allowed")
	}
	io.WriteString(w, "data: last\n\n")
}

// openRequest is a proxied request that stays open until finish.
type openRequest struct {
	g      *gateway
	ch     chan struct{}
	result chan error
}

func (g *gateway) openRequest(uri string) *openRequest {
	g.t.Helper()
	o := &openRequest{g: g, ch: make(chan struct{}), result: make(chan error, 1)}
	g.release.Store(uri, o.ch)
	conn, err := net.Dial("tcp", g.addr)
	if err != nil {
		g.t.Fatal(err)
	}
	g.t.Cleanup(func() { conn.Close() })
	fmt.Fprintf(conn, "GET %s HTTP/1.1\r\nHost: x\r\nAuthorization: Bearer auto\r\n\r\n", uri)
	go func() {
		resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
		if err != nil {
			o.result <- err
			return
		}
		body, err := io.ReadAll(resp.Body)
		if err == nil && !bytes.HasSuffix(body, []byte("data: last\n\n")) {
			err = fmt.Errorf("status %d, body %q", resp.StatusCode, body)
		}
		o.result <- err
	}()
	// Let the gateway accept it, so that it belongs to the current process.
	time.Sleep(100 * time.Millisecond)
	return o
}

func (g *gateway) openStream() *openRequest { g.t.Helper(); return g.openRequest("/v1/stream") }

func (o *openRequest) finish() {
	o.g.t.Helper()
	select {
	case err := <-o.result:
		o.g.t.Fatalf("request ended early: %v", err)
	default:
	}
	closeOnce(o.ch)
	select {
	case err := <-o.result:
		if err != nil {
			o.g.t.Errorf("open request was cut: %v", err)
		}
	case <-time.After(5 * time.Second):
		o.g.t.Error("open request did not finish")
	}
}

// install replaces the binary the way an upgrade does: by rename.
func (g *gateway) install(bin string) {
	g.t.Helper()
	data, err := os.ReadFile(bin)
	if err != nil {
		g.t.Fatal(err)
	}
	g.installBytes(data)
}

func (g *gateway) installScript(body string) { g.installBytes([]byte("#!/bin/sh\n" + body + "\n")) }

func (g *gateway) installBytes(data []byte) {
	g.t.Helper()
	tmp := g.bin + ".new"
	// A concurrent test's fork can briefly hold a file this process wrote open
	// for writing, and executing it then fails with "text file busy". Holding
	// ForkLock keeps a fork from inheriting it.
	syscall.ForkLock.RLock()
	err := os.WriteFile(tmp, data, 0o755)
	syscall.ForkLock.RUnlock()
	if err == nil {
		err = os.Rename(tmp, g.bin)
	}
	if err != nil {
		g.t.Fatal(err)
	}
}

// installHeld installs a wrapper that records its PID in g.starts and becomes
// bin once the returned function is called.
func (g *gateway) installHeld(bin string) (release func()) {
	g.t.Helper()
	g.installScript(fmt.Sprintf(`echo $$ >>%q
while [ ! -e %q ]; do sleep 0.02; done
exec %q "$@"`, g.starts, g.held, bin))
	return func() { g.write(g.held, "") }
}

// waitStarts waits for the wrapper's nth start, fails on any further one, and
// returns the PID of the last.
func (g *gateway) waitStarts(n int) int {
	g.t.Helper()
	var pids []string
	g.waitFor(fmt.Sprintf("start %d of the new binary", n), func() bool {
		data, _ := os.ReadFile(g.starts)
		pids = strings.Fields(string(data))
		return len(pids) >= n
	})
	if len(pids) != n {
		g.t.Fatalf("the new binary was started %d times, want %d", len(pids), n)
	}
	pid, err := strconv.Atoi(pids[n-1])
	if err != nil {
		g.t.Fatal(err)
	}
	return pid
}

func (g *gateway) signal(sig os.Signal) {
	g.t.Helper()
	if err := g.cmd.Process.Signal(sig); err != nil {
		g.t.Fatal(err)
	}
}

func (g *gateway) readMainPID(timeout time.Duration) (int, bool) {
	g.t.Helper()
	_ = g.notify.SetReadDeadline(time.Now().Add(timeout))
	buf := make([]byte, 256)
	n, err := g.notify.Read(buf)
	if err != nil {
		return 0, false
	}
	pid, err := strconv.Atoi(strings.TrimPrefix(string(buf[:n]), "MAINPID="))
	if err != nil {
		g.t.Fatalf("notification %q: %v", buf[:n], err)
	}
	g.t.Cleanup(func() { _ = syscall.Kill(pid, syscall.SIGKILL) })
	return pid, true
}

func (g *gateway) waitMainPID() int {
	g.t.Helper()
	pid, ok := g.readMainPID(testHandoffLimit + 5*time.Second)
	if !ok {
		g.t.Fatal("no MAINPID notification")
	}
	return pid
}

func (g *gateway) waitExit(code int) {
	g.t.Helper()
	select {
	case <-g.exited:
	case <-time.After(10 * time.Second):
		g.t.Fatal("the old process did not exit")
	}
	if got := g.cmd.ProcessState.ExitCode(); got != code {
		g.t.Fatalf("the old process ended with %v, want exit status %d", g.cmd.ProcessState, code)
	}
}

func (g *gateway) assertRunning() {
	g.t.Helper()
	select {
	case <-g.exited:
		g.t.Fatalf("the old process has ended: %v", g.cmd.ProcessState)
	default:
	}
}

func (g *gateway) waitFor(what string, ok func() bool) {
	g.t.Helper()
	for deadline := time.Now().Add(15 * time.Second); !ok(); time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			g.t.Fatalf("timed out waiting for %s", what)
		}
	}
}

func (g *gateway) waitLog(text string) {
	g.t.Helper()
	g.waitFor(fmt.Sprintf("%q in the log", text), func() bool { return strings.Contains(g.read(g.log), text) })
}

// noKeepAlive makes every request open its own connection.
var noKeepAlive = &http.Client{Timeout: 10 * time.Second, Transport: &http.Transport{DisableKeepAlives: true}}

func (g *gateway) waitVersion(version string) {
	g.t.Helper()
	g.waitFor("version "+version, func() bool {
		var health struct{ Version string }
		return json.Unmarshal([]byte(g.get("/_gateway/health")), &health) == nil && health.Version == version
	})
}

func (g *gateway) get(uri string) string {
	g.t.Helper()
	req, _ := http.NewRequest(http.MethodGet, "http://"+g.addr+uri, nil)
	req.Header.Set("Authorization", "Bearer auto")
	resp, err := noKeepAlive.Do(req)
	if err != nil {
		g.t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		g.t.Fatal(err)
	}
	return string(body)
}

func (g *gateway) createPool(name string, header http.Header) *http.Response {
	g.t.Helper()
	req, _ := http.NewRequest(http.MethodPost, "http://"+g.addr+"/_gateway/pool", strings.NewReader(fmt.Sprintf(`{"name":%q}`, name)))
	if header != nil {
		req.Header = header
	}
	resp, err := noKeepAlive.Do(req)
	if err != nil {
		g.t.Fatal(err)
	}
	resp.Body.Close()
	return resp
}

// mustCreatePool retries while the gateway asks for it: a failed handoff logs
// its reason a moment before it accepts writes again.
func (g *gateway) mustCreatePool(name string) {
	g.t.Helper()
	var status int
	g.waitFor("the admin write", func() bool {
		status = g.createPool(name, nil).StatusCode
		return status != http.StatusServiceUnavailable
	})
	if status != http.StatusCreated {
		g.t.Fatalf("create pool: status %d, want 201", status)
	}
}

// connectEvery opens a new connection per interval until the returned function
// is called, which reports the attempts and the failures.
func (g *gateway) connectEvery(interval time.Duration) (stop func() (int, []error)) {
	ctx, cancel := context.WithCancel(context.Background())
	g.t.Cleanup(cancel)
	var (
		mu    sync.Mutex
		wg    sync.WaitGroup
		tries int
		errs  []error
	)
	url := "http://" + g.addr + "/_gateway/health"
	attempt := func() {
		defer wg.Done()
		resp, err := noKeepAlive.Get(url)
		if err == nil {
			_, err = io.Copy(io.Discard, resp.Body)
			resp.Body.Close()
		}
		mu.Lock()
		defer mu.Unlock()
		tries++
		if err != nil {
			errs = append(errs, err)
		}
	}
	wg.Add(1)
	go func() {
		defer wg.Done()
		tick := time.NewTicker(interval)
		defer tick.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-tick.C:
				wg.Add(1)
				go attempt()
			}
		}
	}()
	return func() (int, []error) { cancel(); wg.Wait(); return tries, errs }
}

func (g *gateway) read(path string) string {
	g.t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		g.t.Fatal(err)
	}
	return string(data)
}

func (g *gateway) write(path, content string) {
	g.t.Helper()
	if err := os.WriteFile(path, []byte(content), 0o600); err != nil {
		g.t.Fatal(err)
	}
}
