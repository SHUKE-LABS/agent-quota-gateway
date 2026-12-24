package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"testing"

	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/configfile"
)

// guardedHandler wires the cross-origin (issue #405) and SHARED_WRITE_ALLOW
// (issue #349) guards the way run() does — inside WorkerNamespaceMiddleware,
// directly around the mux — with the real disable handler (so a denied write
// can be checked against pool state) and stubs for the read and proxy routes
// the guards must leave alone.
func guardedHandler(t *testing.T, allow []netip.Prefix) (http.Handler, *auto.Pools) {
	t.Helper()
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_B", "sk-ant-b")
	pools := loadPools(t)
	ok := func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) }
	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/quota", ok)
	mux.HandleFunc("/_gateway/pool", ok)
	mux.HandleFunc("/_gateway/clear", ok)
	mux.HandleFunc("POST /_gateway/pool/{name}/member/{nick}/disable", disableMemberHandler(pools, configfile.PersistenceState{}))
	mux.HandleFunc("/", ok)
	return backend.WorkerNamespaceMiddleware(crossOriginMiddleware(writeAllowMiddleware(allow, mux))), pools
}

func serveFrom(h http.Handler, method, path, remoteAddr string, header http.Header) *httptest.ResponseRecorder {
	req := httptest.NewRequest(method, path, nil)
	req.RemoteAddr = remoteAddr
	for k, v := range header {
		req.Header[k] = v
	}
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

func memberADisabled(pools *auto.Pools) bool {
	return pools.CurrentRegistry().Spec().Pools["auto"].Members["a"].Disabled
}

var testWriteAllow = []netip.Prefix{netip.MustParsePrefix("100.64.1.2/32")}

const (
	allowedPeer = "100.64.1.2:51000"
	deniedPeer  = "100.64.9.9:51000"
	disablePath = "/_gateway/pool/auto/member/a/disable"
)

func TestWriteAllow_unsetLeavesWritesOpen(t *testing.T) {
	h, pools := guardedHandler(t, nil)
	if rec := serveFrom(h, http.MethodPost, disablePath, deniedPeer, nil); rec.Code != http.StatusOK {
		t.Fatalf("unset allowlist: status=%d, want 200", rec.Code)
	}
	if !memberADisabled(pools) {
		t.Fatal("unset allowlist: write did not apply")
	}
}

func TestWriteAllow_allowedPeerWrites(t *testing.T) {
	h, pools := guardedHandler(t, testWriteAllow)
	if rec := serveFrom(h, http.MethodPost, disablePath, allowedPeer, nil); rec.Code != http.StatusOK {
		t.Fatalf("allowed peer: status=%d, want 200", rec.Code)
	}
	if !memberADisabled(pools) {
		t.Fatal("allowed peer: write did not apply")
	}
}

func TestWriteAllow_loopbackAlwaysWrites(t *testing.T) {
	for _, peer := range []string{"127.0.0.1:51000", "[::1]:51000"} {
		h, pools := guardedHandler(t, testWriteAllow)
		if rec := serveFrom(h, http.MethodPost, disablePath, peer, nil); rec.Code != http.StatusOK {
			t.Fatalf("loopback %s: status=%d, want 200", peer, rec.Code)
		}
		if !memberADisabled(pools) {
			t.Fatalf("loopback %s: write did not apply", peer)
		}
	}
}

func TestWriteAllow_deniedPeerGets403AndStateUnchanged(t *testing.T) {
	h, pools := guardedHandler(t, testWriteAllow)
	rec := serveFrom(h, http.MethodPost, disablePath, deniedPeer, nil)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("denied peer: status=%d, want 403", rec.Code)
	}
	var body struct {
		Error string `json:"error"`
	}
	if err := json.Unmarshal(rec.Body.Bytes(), &body); err != nil || body.Error == "" {
		t.Fatalf("denied peer: body %q is not a JSON {error} (the UI banner reads .error): %v", rec.Body.String(), err)
	}
	if memberADisabled(pools) {
		t.Fatal("denied peer: write reached the handler and changed pool state")
	}
}

// TestWriteAllow_forwardedHeaderDoesNotBypass: the gateway sits behind no
// proxy, so X-Forwarded-For / Forwarded are client-controlled and must not
// stand in for the TCP peer.
func TestWriteAllow_forwardedHeaderDoesNotBypass(t *testing.T) {
	h, pools := guardedHandler(t, testWriteAllow)
	header := http.Header{
		"X-Forwarded-For": {"100.64.1.2"},
		"X-Real-Ip":       {"100.64.1.2"},
		"Forwarded":       {"for=100.64.1.2"},
	}
	if rec := serveFrom(h, http.MethodPost, disablePath, deniedPeer, header); rec.Code != http.StatusForbidden {
		t.Fatalf("forwarded header: status=%d, want 403", rec.Code)
	}
	if memberADisabled(pools) {
		t.Fatal("forwarded header: write changed pool state")
	}
}

// TestWriteAllow_namespacedGatewayWriteDenied: WorkerNamespaceMiddleware
// rewrites /_aqg/w/<nick>/_gateway/... to /_gateway/..., which the mux serves
// as an admin route — the guard must see the rewritten path.
func TestWriteAllow_namespacedGatewayWriteDenied(t *testing.T) {
	h, pools := guardedHandler(t, testWriteAllow)
	if rec := serveFrom(h, http.MethodPost, "/_aqg/w/worker-1"+disablePath, deniedPeer, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("namespaced write: status=%d, want 403", rec.Code)
	}
	if memberADisabled(pools) {
		t.Fatal("namespaced write: changed pool state")
	}
	if rec := serveFrom(h, http.MethodDelete, "/_gateway/clear", deniedPeer, nil); rec.Code != http.StatusForbidden {
		t.Fatalf("DELETE /_gateway/clear: status=%d, want 403", rec.Code)
	}
}

// TestWriteAllow_readsAndProxyUntouched: fleet clients outside the allowlist
// keep the reads and proxy paths they need on the same port.
func TestWriteAllow_readsAndProxyUntouched(t *testing.T) {
	h, _ := guardedHandler(t, testWriteAllow)
	cases := []struct{ method, path string }{
		{http.MethodGet, "/_gateway/quota?backend=auto"},
		{http.MethodGet, "/_gateway/pool"},
		{http.MethodHead, "/_gateway/pool"},
		{http.MethodPost, "/v1/messages"},
		{http.MethodPost, "/_aqg/w/worker-1/v1/messages"},
		{http.MethodPost, "/responses"},
	}
	for _, c := range cases {
		if rec := serveFrom(h, c.method, c.path, deniedPeer, nil); rec.Code != http.StatusOK {
			t.Errorf("%s %s from denied peer: status=%d, want 200", c.method, c.path, rec.Code)
		}
	}
}

func TestWriteAllow_unparseablePeerDenied(t *testing.T) {
	h, _ := guardedHandler(t, testWriteAllow)
	if rec := serveFrom(h, http.MethodPost, disablePath, "not-an-addr", nil); rec.Code != http.StatusForbidden {
		t.Fatalf("unparseable peer: status=%d, want 403", rec.Code)
	}
}

const loopbackPeer = "127.0.0.1:51000"

// serveFrom's requests carry httptest's default Host, "example.com".
var crossOriginHeaders = map[string]http.Header{
	"cross-site":                                {"Sec-Fetch-Site": {"cross-site"}},
	"same-site":                                 {"Sec-Fetch-Site": {"same-site"}},
	"empty Sec-Fetch-Site":                      {"Sec-Fetch-Site": {""}},
	"cross-site with matching Origin":           {"Sec-Fetch-Site": {"cross-site"}, "Origin": {"http://example.com"}},
	"empty Sec-Fetch-Site with matching Origin": {"Sec-Fetch-Site": {""}, "Origin": {"http://example.com"}},
	"foreign Origin":                            {"Origin": {"https://evil.example"}},
	"other port":                                {"Origin": {"http://example.com:8081"}},
	"null Origin":                               {"Origin": {"null"}},
	"empty Origin":                              {"Origin": {""}},
	"unparseable Origin":                        {"Origin": {"http://[::1"}},
}

// TestCrossOrigin_everyWriteRouteRefused lists the write routes run()
// registers. No handler running is what guarantees unchanged state.
func TestCrossOrigin_everyWriteRouteRefused(t *testing.T) {
	routes := []struct{ method, path string }{
		{http.MethodPost, "/_gateway/pool"},
		{http.MethodDelete, "/_gateway/pool/auto"},
		{http.MethodPost, "/_gateway/pool/auto/rename"},
		{http.MethodPost, "/_gateway/pool/auto/priority"},
		{http.MethodPost, "/_gateway/pool/auto/concurrency"},
		{http.MethodPost, "/_gateway/pool/auto/member/a"},
		{http.MethodDelete, "/_gateway/pool/auto/member/a"},
		{http.MethodPost, "/_gateway/pool/auto/member/a/move"},
		{http.MethodPost, "/_gateway/pool/auto/member/a/enable"},
		{http.MethodPost, "/_gateway/pool/auto/member/a/disable"},
		{http.MethodPost, "/_gateway/pool/auto/member/a/reprobe"},
		{http.MethodPost, "/_gateway/clear"},
		{http.MethodPost, "/_gateway/debug"},
	}
	reached := false
	h := backend.WorkerNamespaceMiddleware(crossOriginMiddleware(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
		reached = true
	})))
	for name, header := range crossOriginHeaders {
		for _, route := range routes {
			for _, prefix := range []string{"", "/_aqg/w/worker-1"} {
				reached = false
				rec := serveFrom(h, route.method, prefix+route.path, loopbackPeer, header)
				if rec.Code != http.StatusForbidden || reached {
					t.Errorf("%s: %s %s: status=%d reached=%v, want 403 before any handler", name, route.method, prefix+route.path, rec.Code, reached)
				}
			}
		}
	}
}

func TestCrossOrigin_refusalLeavesStateUnchanged(t *testing.T) {
	for name, header := range crossOriginHeaders {
		h, pools := guardedHandler(t, nil)
		rec := serveFrom(h, http.MethodPost, disablePath, loopbackPeer, header)
		var body struct {
			Error string `json:"error"`
		}
		if err := json.Unmarshal(rec.Body.Bytes(), &body); rec.Code != http.StatusForbidden || err != nil || body.Error == "" {
			t.Errorf("%s: status=%d body=%q, want 403 with a JSON {error}", name, rec.Code, rec.Body.String())
		}
		if memberADisabled(pools) {
			t.Errorf("%s: write changed pool state", name)
		}
	}
}

func TestCrossOrigin_sameOriginAndNonBrowserWrite(t *testing.T) {
	cases := map[string]struct {
		host   string
		header http.Header
	}{
		"neither header":               {"127.0.0.1:8080", nil},
		"same-origin":                  {"127.0.0.1:8080", http.Header{"Sec-Fetch-Site": {"same-origin"}}},
		"none":                         {"127.0.0.1:8080", http.Header{"Sec-Fetch-Site": {"none"}}},
		"matching Origin with port":    {"100.64.1.1:9949", http.Header{"Origin": {"http://100.64.1.1:9949"}}},
		"matching Origin without port": {"gateway.ts.net", http.Header{"Origin": {"http://gateway.ts.net"}}},
		"Sec-Fetch-Site wins over a foreign Origin": {"127.0.0.1:8080", http.Header{"Sec-Fetch-Site": {"same-origin"}, "Origin": {"https://evil.example"}}},
	}
	for name, c := range cases {
		h, pools := guardedHandler(t, nil)
		req := httptest.NewRequest(http.MethodPost, disablePath, nil)
		req.Host = c.host
		req.Header = c.header
		rec := httptest.NewRecorder()
		h.ServeHTTP(rec, req)
		if rec.Code != http.StatusOK || !memberADisabled(pools) {
			t.Errorf("%s: status=%d disabled=%v, want the write to apply", name, rec.Code, memberADisabled(pools))
		}
	}
}

// TestCrossOrigin_nullOriginEmptyHost: "null" parses to an empty host, which
// must not count as equal to the empty Host an HTTP/1.0 request can have.
func TestCrossOrigin_nullOriginEmptyHost(t *testing.T) {
	h, pools := guardedHandler(t, nil)
	req := httptest.NewRequest(http.MethodPost, disablePath, nil)
	req.Host = ""
	req.Header.Set("Origin", "null")
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	if rec.Code != http.StatusForbidden || memberADisabled(pools) {
		t.Fatalf("status=%d disabled=%v, want 403 and unchanged state", rec.Code, memberADisabled(pools))
	}
}

func TestCrossOrigin_readsAndProxyUntouched(t *testing.T) {
	h, _ := guardedHandler(t, nil)
	routes := []struct{ method, path string }{
		{http.MethodGet, "/_gateway/quota?backend=auto"},
		{http.MethodGet, "/_gateway/pool"},
		{http.MethodHead, "/_gateway/pool"},
		{http.MethodPost, "/v1/messages"},
		{http.MethodDelete, "/v1/files/x"},
		{http.MethodPost, "/_aqg/w/worker-1/v1/messages"},
	}
	for name, header := range crossOriginHeaders {
		for _, route := range routes {
			if rec := serveFrom(h, route.method, route.path, loopbackPeer, header); rec.Code != http.StatusOK {
				t.Errorf("%s: %s %s: status=%d, want 200", name, route.method, route.path, rec.Code)
			}
		}
	}
}

// TestCrossOrigin_bothGuardsMustPass: neither guard excuses the other.
func TestCrossOrigin_bothGuardsMustPass(t *testing.T) {
	crossSite := http.Header{"Sec-Fetch-Site": {"cross-site"}}
	sameOrigin := http.Header{"Sec-Fetch-Site": {"same-origin"}}
	cases := []struct {
		name, peer string
		header     http.Header
		want       int
	}{
		{"allowed peer, cross-site", allowedPeer, crossSite, http.StatusForbidden},
		{"denied peer, same-origin", deniedPeer, sameOrigin, http.StatusForbidden},
		{"allowed peer, same-origin", allowedPeer, sameOrigin, http.StatusOK},
	}
	for _, c := range cases {
		h, pools := guardedHandler(t, testWriteAllow)
		rec := serveFrom(h, http.MethodPost, disablePath, c.peer, c.header)
		if rec.Code != c.want || memberADisabled(pools) != (c.want == http.StatusOK) {
			t.Errorf("%s: status=%d disabled=%v, want %d", c.name, rec.Code, memberADisabled(pools), c.want)
		}
	}
}
