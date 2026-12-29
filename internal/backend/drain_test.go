package backend

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// These tests write raw HTTP over TCP. net/http's client reads the response
// while it is still sending, which hides the failure of issue #442.

// dialTest must be called after srv.Close is registered with t.Cleanup: Close
// waits for open connections, so the connection has to be closed first.
func dialTest(t *testing.T, srv *httptest.Server, timeout time.Duration) net.Conn {
	t.Helper()
	conn, err := net.Dial("tcp", srv.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { conn.Close() })
	if err := conn.SetDeadline(time.Now().Add(timeout)); err != nil {
		t.Fatal(err)
	}
	return conn
}

func requestHead(path string, contentLength int, extra string) string {
	return fmt.Sprintf("POST %s HTTP/1.1\r\nHost: gateway\r\nAuthorization: Bearer auto\r\nContent-Length: %d\r\n%s\r\n", path, contentLength, extra)
}

func readAnswer(t *testing.T, conn net.Conn) (*http.Response, string) {
	t.Helper()
	resp, err := http.ReadResponse(bufio.NewReader(conn), nil)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response body: %v", err)
	}
	return resp, string(body)
}

func unreachable(t *testing.T) http.Handler {
	return http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		t.Error("request reached the proxy handler")
	})
}

func TestEarlyAnswer_reachesClientThatUploadsFirst(t *testing.T) {
	exhausted := &stubRouter{ok: true, exhausted: true, retryAfter: 90 * time.Second}
	cases := []struct {
		name       string
		handler    http.Handler
		path       string
		status     int
		retryAfter string
		body       string
	}{
		{"pool dry", Middleware(exhausted, unreachable(t)), "/v1/messages",
			http.StatusServiceUnavailable, "90", `{"error":"all backends rate-limited"}`},
		{"unknown selector", Middleware(&stubRouter{}, unreachable(t)), "/v1/messages",
			http.StatusForbidden, "", `{"error":"unknown backend selector"}`},
		{"invalid worker namespace", WorkerNamespaceMiddleware(unreachable(t)), "/_aqg/w/agent-a",
			http.StatusBadRequest, "", `{"error":"invalid worker namespace"}`},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			t.Cleanup(srv.Close)
			conn := dialTest(t, srv, 15*time.Second)

			const size = 4 << 20
			if _, err := io.WriteString(conn, requestHead(tc.path, size, "")); err != nil {
				t.Fatalf("write head: %v", err)
			}
			if n, err := conn.Write(bytes.Repeat([]byte("x"), size)); err != nil {
				t.Fatalf("write body: %v after %d bytes", err, n)
			}

			resp, body := readAnswer(t, conn)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d, want %d", resp.StatusCode, tc.status)
			}
			if got := resp.Header.Get("Retry-After"); got != tc.retryAfter {
				t.Errorf("Retry-After = %q, want %q", got, tc.retryAfter)
			}
			if got := resp.Header.Get("Content-Type"); got != "application/json" {
				t.Errorf("Content-Type = %q, want application/json", got)
			}
			if body != tc.body {
				t.Errorf("body = %q, want %q", body, tc.body)
			}
		})
	}
}

// A client that stops sending is released at the time limit. The small case
// has less than 256 KiB outstanding, where net/http reads the rest itself when
// the reply is written: that read needs the deadline too.
func TestDrainBody_releasesStalledClient(t *testing.T) {
	for _, size := range []int{4 << 20, 100 << 10} {
		t.Run(fmt.Sprintf("%d bytes announced", size), func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				drainBody(w, r, maxInspectedBody, 100*time.Millisecond)
				w.WriteHeader(http.StatusForbidden)
			}))
			t.Cleanup(srv.Close)
			conn := dialTest(t, srv, 5*time.Second)

			if _, err := io.WriteString(conn, requestHead("/v1/messages", size, "")+"partial"); err != nil {
				t.Fatal(err)
			}
			if resp, _ := readAnswer(t, conn); resp.StatusCode != http.StatusForbidden {
				t.Errorf("status = %d, want 403", resp.StatusCode)
			}
		})
	}
}

type countingBody struct {
	io.ReadCloser
	n *atomic.Int64
}

func (c countingBody) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	c.n.Add(int64(n))
	return n, err
}

func TestDrainBody_stopsAtByteLimit(t *testing.T) {
	const limit = 1 << 20
	var read atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		r.Body = countingBody{r.Body, &read}
		drainBody(w, r, limit, 5*time.Second)
		w.WriteHeader(http.StatusForbidden)
	}))
	t.Cleanup(srv.Close)
	conn := dialTest(t, srv, 10*time.Second)

	// The write fails once the server gives up on the body, so the answer is
	// read at the same time.
	const size = 4 << 20
	go func() {
		_, _ = io.WriteString(conn, requestHead("/v1/messages", size, ""))
		_, _ = conn.Write(bytes.Repeat([]byte("x"), size))
	}()
	if resp, _ := readAnswer(t, conn); resp.StatusCode != http.StatusForbidden {
		t.Errorf("status = %d, want 403", resp.StatusCode)
	}
	if got := read.Load(); got != limit {
		t.Errorf("read %d body bytes, want exactly the limit %d", got, limit)
	}
}

// A client that asks first gets the answer without being told to upload.
func TestEarlyAnswer_doesNotInviteUpload(t *testing.T) {
	srv := httptest.NewServer(Middleware(&stubRouter{}, unreachable(t)))
	t.Cleanup(srv.Close)
	conn := dialTest(t, srv, 5*time.Second)

	if _, err := io.WriteString(conn, requestHead("/v1/messages", 4<<20, "Expect: 100-continue\r\n")); err != nil {
		t.Fatal(err)
	}
	if resp, _ := readAnswer(t, conn); resp.StatusCode != http.StatusForbidden {
		t.Errorf("first status = %d, want 403 with no 100 Continue before it", resp.StatusCode)
	}
}
