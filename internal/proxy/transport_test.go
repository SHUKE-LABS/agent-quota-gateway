package proxy

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"os/exec"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
)

// newHTTP2Server starts a TLS server that speaks HTTP/2.
func newHTTP2Server(t *testing.T, h http.HandlerFunc) *httptest.Server {
	t.Helper()
	srv := httptest.NewUnstartedServer(h)
	srv.EnableHTTP2 = true
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return srv
}

// testTransport is the production transport, trusting srv's certificate.
func testTransport(t *testing.T, srv *httptest.Server) *http.Transport {
	t.Helper()
	tr := newTransport()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())
	tr.TLSClientConfig = &tls.Config{RootCAs: roots}
	t.Cleanup(tr.CloseIdleConnections)
	return tr
}

// shortenPings leaves a missing HTTP2 config missing, so that dropping it from
// newTransport shows up as a hung request, the failure users would see.
func shortenPings(tr *http.Transport, send, ping time.Duration) {
	if tr.HTTP2 != nil {
		tr.HTTP2.SendPingTimeout = send
		tr.HTTP2.PingTimeout = ping
	}
}

// roundTrip sends one request through the proxy handler over tr.
func roundTrip(t *testing.T, ctx context.Context, tr *http.Transport, baseURL, path string) *httptest.ResponseRecorder {
	t.Helper()
	h, err := newHandler(nil, nil, tr)
	if err != nil {
		t.Fatalf("newHandler: %v", err)
	}
	b := backend.Backend{Pool: "p", Nick: "n", Credential: "test-credential", BaseURL: baseURL}
	req := httptest.NewRequest(http.MethodPost, path, strings.NewReader("{}"))
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req.WithContext(backend.WithBackend(ctx, b)))
	return rec
}

// relay is a TCP forwarder that can silently drop the traffic of the
// connections it already carries, as a vanished network path does: both ends
// stay open and nothing reports an error.
type relay struct {
	ln       net.Listener
	target   string
	upBytes  atomic.Int64 // client-to-server bytes seen
	mu       sync.Mutex
	conns    []net.Conn
	dropped  []*atomic.Bool
	accepted int
}

func newRelay(t *testing.T, target string) *relay {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	r := &relay{ln: ln, target: target}
	go r.serve()
	t.Cleanup(func() {
		ln.Close()
		r.mu.Lock()
		defer r.mu.Unlock()
		for _, c := range r.conns {
			c.Close()
		}
	})
	return r
}

func (r *relay) serve() {
	for {
		client, err := r.ln.Accept()
		if err != nil {
			return
		}
		server, err := net.Dial("tcp", r.target)
		if err != nil {
			client.Close()
			continue
		}
		drop := &atomic.Bool{}
		r.mu.Lock()
		r.accepted++
		r.conns = append(r.conns, client, server)
		r.dropped = append(r.dropped, drop)
		r.mu.Unlock()
		go forward(server, client, drop, &r.upBytes)
		go forward(client, server, drop, nil)
	}
}

func forward(dst, src net.Conn, drop *atomic.Bool, seen *atomic.Int64) {
	defer dst.Close()
	defer src.Close()
	buf := make([]byte, 32<<10)
	for {
		n, err := src.Read(buf)
		if seen != nil {
			seen.Add(int64(n))
		}
		if n > 0 && !drop.Load() {
			if _, werr := dst.Write(buf[:n]); werr != nil {
				return
			}
		}
		if err != nil {
			return
		}
	}
}

// dropExisting silences every connection accepted so far; later ones work.
func (r *relay) dropExisting() {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, d := range r.dropped {
		d.Store(true)
	}
}

func (r *relay) acceptedConns() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accepted
}

// Issue #421: with no HTTP/2 pings, a connection whose network path vanished
// stayed in the pool and hung every request sent to that upstream.
func TestTransport_deadHTTP2ConnectionIsReplaced(t *testing.T) {
	// Well under the production ping interval, so that neither a missing
	// HTTP2 config nor unshortened intervals can pass.
	const deadline = 5 * time.Second

	inFlight := make(chan struct{})
	srv := newHTTP2Server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("upstream saw %s, want HTTP/2", r.Proto)
		}
		if r.URL.Path == "/v1/hang" {
			close(inFlight)
			<-r.Context().Done()
			return
		}
		io.WriteString(w, "ok")
	})
	rl := newRelay(t, srv.Listener.Addr().String())
	baseURL := "https://" + rl.ln.Addr().String()
	tr := testTransport(t, srv)
	shortenPings(tr, 200*time.Millisecond, 500*time.Millisecond)

	go func() {
		<-inFlight
		rl.dropExisting()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), deadline)
	defer cancel()
	rec := roundTrip(t, ctx, tr, baseURL, "/v1/hang")
	if ctx.Err() != nil {
		t.Fatalf("in-flight request hung for %v on a dead connection", deadline)
	}
	if rec.Code != http.StatusBadGateway {
		t.Fatalf("in-flight request: status %d, want 502", rec.Code)
	}

	ctx2, cancel2 := context.WithTimeout(context.Background(), deadline)
	defer cancel2()
	rec = roundTrip(t, ctx2, tr, baseURL, "/v1/messages")
	if rec.Code != http.StatusOK || rec.Body.String() != "ok" {
		t.Fatalf("next request: status %d body %q, want 200 \"ok\"", rec.Code, rec.Body)
	}
	if got := rl.acceptedConns(); got != 2 {
		t.Errorf("relay accepted %d connections, want 2 (the dead one and its replacement)", got)
	}
}

// Pings must not turn into a limit on how long a healthy stream may pause.
func TestTransport_silentHealthyHTTP2StreamCompletes(t *testing.T) {
	const (
		send = 100 * time.Millisecond
		ping = time.Second
	)
	var rl *relay
	srv := newHTTP2Server(t, func(w http.ResponseWriter, r *http.Request) {
		if r.ProtoMajor != 2 {
			t.Errorf("upstream saw %s, want HTTP/2", r.Proto)
		}
		w.Header().Set("Content-Type", "text/event-stream")
		io.WriteString(w, "data: first\n\n")
		w.(http.Flusher).Flush()

		// Let connection setup frames settle, then count what the client
		// sends during the silence: only pings can account for it.
		time.Sleep(2 * send)
		before := rl.upBytes.Load()
		time.Sleep(send + ping + 200*time.Millisecond)
		if rl.upBytes.Load() == before {
			t.Error("no ping during the silence, so this test proves nothing")
		}
		io.WriteString(w, "data: last\n\n")
	})
	rl = newRelay(t, srv.Listener.Addr().String())
	tr := testTransport(t, srv)
	shortenPings(tr, send, ping)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	rec := roundTrip(t, ctx, tr, "https://"+rl.ln.Addr().String(), "/v1/messages")
	if want := "data: first\n\ndata: last\n\n"; rec.Code != http.StatusOK || rec.Body.String() != want {
		t.Fatalf("status %d body %q, want 200 %q", rec.Code, rec.Body, want)
	}
}

// net/http reads the proxy variables once per process, so the checks run in a
// child process that starts with them set.
func TestTransport_honoursProxyEnvironment(t *testing.T) {
	const childMarker = "AQG_TEST_PROXY_CHILD"
	if os.Getenv(childMarker) == "" {
		exe, err := os.Executable()
		if err != nil {
			t.Fatalf("executable: %v", err)
		}
		cmd := exec.Command(exe, "-test.run=^"+t.Name()+"$", "-test.v")
		for _, kv := range os.Environ() {
			name, _, _ := strings.Cut(kv, "=")
			switch strings.ToUpper(name) {
			case "HTTP_PROXY", "HTTPS_PROXY", "NO_PROXY", "ALL_PROXY", "REQUEST_METHOD":
				continue
			}
			cmd.Env = append(cmd.Env, kv)
		}
		cmd.Env = append(cmd.Env, childMarker+"=1",
			"HTTPS_PROXY=http://proxy.invalid:3128", "NO_PROXY=example.com")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("child: %v\n%s", err, out)
		}
		if !strings.Contains(string(out), "--- PASS: "+t.Name()) {
			t.Fatalf("child did not run the test:\n%s", out)
		}
		return
	}

	var connects []string
	proxySrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		connects = append(connects, r.Method+" "+r.Host)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer proxySrv.Close()
	// httptest's certificate is valid for example.com.
	direct := newHTTP2Server(t, func(w http.ResponseWriter, r *http.Request) { io.WriteString(w, "direct") })

	// Names never reach DNS: the dialer maps the two expected addresses to
	// local servers and refuses anything else.
	var dials []string
	tr := testTransport(t, direct)
	tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
		dials = append(dials, addr)
		target := map[string]string{
			"proxy.invalid:3128": proxySrv.Listener.Addr().String(),
			"example.com:443":    direct.Listener.Addr().String(),
		}[addr]
		if target == "" {
			return nil, errors.New("unexpected dial to " + addr)
		}
		return (&net.Dialer{}).DialContext(ctx, network, target)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	roundTrip(t, ctx, tr, "https://upstream.invalid", "/v1/messages")
	if want := []string{"proxy.invalid:3128"}; !slices.Equal(dials, want) {
		t.Errorf("proxied upstream: dialled %q, want %q", dials, want)
	}
	if want := []string{"CONNECT upstream.invalid:443"}; !slices.Equal(connects, want) {
		t.Errorf("proxy received %q, want %q", connects, want)
	}

	dials, connects = nil, nil
	rec := roundTrip(t, ctx, tr, "https://example.com", "/v1/messages")
	if rec.Code != http.StatusOK || rec.Body.String() != "direct" {
		t.Errorf("NO_PROXY upstream: status %d body %q, want 200 \"direct\"", rec.Code, rec.Body)
	}
	if want := []string{"example.com:443"}; !slices.Equal(dials, want) || len(connects) != 0 {
		t.Errorf("NO_PROXY upstream: dialled %q, proxy received %q; want a direct dial", dials, connects)
	}
}

func TestTransport_timeouts(t *testing.T) {
	tr := newTransport()
	if tr.HTTP2 == nil || tr.HTTP2.SendPingTimeout != 15*time.Second || tr.HTTP2.PingTimeout != 15*time.Second {
		t.Errorf("HTTP2 = %+v, want 15s ping interval and timeout", tr.HTTP2)
	}
	// The dial timeout sits inside the dialer cloned from
	// http.DefaultTransport; a nil DialContext would mean no timeout.
	if tr.DialContext == nil {
		t.Error("DialContext is nil, so dials have no timeout")
	}
	if tr.TLSHandshakeTimeout <= 0 {
		t.Error("TLS handshakes have no timeout")
	}
	if tr.IdleConnTimeout != 90*time.Second {
		t.Errorf("IdleConnTimeout = %v, want 90s", tr.IdleConnTimeout)
	}
	if !tr.DisableCompression {
		t.Error("DisableCompression is off")
	}
	if tr.ResponseHeaderTimeout != 0 {
		t.Errorf("ResponseHeaderTimeout = %v, want none: slow first tokens are normal", tr.ResponseHeaderTimeout)
	}
}
