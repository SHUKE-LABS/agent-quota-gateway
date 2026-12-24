package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/configfile"
	"github.com/shukebeta/agent-quota-gateway/internal/logging"
	"github.com/shukebeta/agent-quota-gateway/internal/persist"
	"github.com/shukebeta/agent-quota-gateway/internal/poller"
	"github.com/shukebeta/agent-quota-gateway/internal/proxy"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// scrubPoolEnv removes all ambient AQG_POOL_* variables from the process
// environment for the duration of the test, mirroring the helper in
// internal/auto so this test package is also independent of a developer's
// shell settings.
func scrubPoolEnv(t *testing.T) {
	t.Helper()
	for _, kv := range os.Environ() {
		k, _, ok := strings.Cut(kv, "=")
		if ok && strings.HasPrefix(k, backend.EnvPrefix) {
			t.Setenv(k, "")
			os.Unsetenv(k) //nolint:errcheck // only fails on empty key
		}
	}
}

// poolView decodes a /_gateway/quota?backend=<pool> response: the active
// member's snapshot plus the active_backend field.
type poolView struct {
	quota.Snapshot
	ActiveBackend string `json:"active_backend"`
}

// mkObserver mirrors the observer run() wires: it files snapshots that
// carry quota data under the resolved backend's quota key.
func mkObserver(store *quota.Store) proxy.ResponseObserver {
	return func(resp *http.Response) {
		snap := quota.Extract(resp)
		if !snap.HasData() {
			return
		}
		key := defaultBackendKey
		if resp.Request != nil {
			if b, ok := backend.FromContext(resp.Request.Context()); ok {
				key = b.QuotaKey()
			}
		}
		store.Put(key, snap)
	}
}

// TestIntegration_fullStack is the end-to-end smoke test for the gateway:
// it rebuilds the same mux `run()` wires (config is stubbed inline so the
// test does not depend on the ambient environment), points a single-member
// "auto" pool at a fake upstream that streams SSE events with Anthropic
// rate-limit headers, and asserts:
//
//   - streaming passthrough works (first SSE event arrives within 150ms)
//   - the gateway swaps in the backend's real credential and drops the selector
//   - the quota snapshot is readable via GET /_gateway/quota?backend=auto
//   - GET /_gateway/health returns 200 with {"status":"ok","version":"dev"}
//   - no credential headers or request body bytes appear in the stderr log
func TestIntegration_fullStack(t *testing.T) {
	// Capture stderr so the logging middleware does not contaminate the
	// test runner output, and so we can grep the captured stream for
	// credential leakage.
	r, w, err := os.Pipe()
	if err != nil {
		t.Fatalf("pipe: %v", err)
	}
	oldStderr := os.Stderr
	os.Stderr = w
	t.Cleanup(func() { os.Stderr = oldStderr })

	var logBuf bytes.Buffer
	logDone := make(chan struct{})
	go func() {
		_, _ = logBuf.ReadFrom(r)
		close(logDone)
	}()

	// Fake upstream: streams three SSE events with rate-limit headers,
	// flushing between each. It records the credential headers it received
	// so the test can prove the gateway swapped in the backend's real
	// credential and dropped the selector.
	const realCred = "sk-ant-api-real-upstream-cred"
	var gotUpstreamKey, gotUpstreamAuth string
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotUpstreamKey = r.Header.Get("x-api-key")
		gotUpstreamAuth = r.Header.Get("Authorization")
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("anthropic-version", "2023-06-01")
		w.Header().Set("anthropic-ratelimit-unified-status", "allowed")
		w.Header().Set("anthropic-ratelimit-unified-5h-utilization", "0.25")
		w.Header().Set("anthropic-ratelimit-unified-5h-reset", "1781352600")
		w.Header().Set("anthropic-ratelimit-unified-7d-utilization", "0.07")
		w.Header().Set("anthropic-organization-id", "org_test123")
		w.WriteHeader(http.StatusOK)

		flusher, ok := w.(http.Flusher)
		if !ok {
			t.Fatal("upstream ResponseWriter is not an http.Flusher")
		}
		for i := 0; i < 3; i++ {
			fmt.Fprintf(w, "event: message\ndata: {\"chunk\":%d}\n\n", i)
			flusher.Flush()
			time.Sleep(100 * time.Millisecond)
		}
	})
	upSrv := httptest.NewServer(upstream)
	t.Cleanup(upSrv.Close)

	// Rebuild the wiring `run()` produces. The pool default upstream is the
	// fake server. The backend "test-backend" in pool "auto" owns the real
	// upstream credential; the client only ever sends the pool name.
	t.Setenv("AQG_POOL_AUTO_BACKEND_TEST_BACKEND", realCred)
	registry, err := backend.Load(upSrv.URL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	store := quota.NewStore()
	proxyHandler, err := proxy.New(mkObserver(store), pools.ModifyResponse)
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/health", healthHandler(configfile.PersistenceState{}, nil))
	mux.HandleFunc("/_gateway/quota", quotaHandler(store, pools, nil))
	mux.Handle("/", backend.Middleware(pools, proxyHandler))

	handler := logging.Middleware(mux)
	gw := httptest.NewServer(handler)
	t.Cleanup(gw.Close)

	// 1. Streaming passthrough. The client names the pool by putting it in
	// the bearer token (where Claude Code puts ANTHROPIC_AUTH_TOKEN) and
	// sends a stray x-api-key the gateway must drop.
	req, err := http.NewRequest(http.MethodPost, gw.URL+"/v1/messages", strings.NewReader(`{"secret":"prompt-body-should-not-leak"}`))
	if err != nil {
		t.Fatalf("req: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("x-api-key", "client-supplied-attacker-key")
	req.Header.Set("Authorization", "Bearer auto")

	start := time.Now()
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 0, 64*1024), 1024*1024)
	var firstAt time.Duration
	for scanner.Scan() {
		line := scanner.Text()
		if firstAt == 0 && strings.HasPrefix(line, "event: message") {
			firstAt = time.Since(start)
		}
	}
	if err := scanner.Err(); err != nil {
		t.Fatalf("scan: %v", err)
	}
	if firstAt == 0 {
		t.Fatal("never received first SSE event")
	}
	if firstAt > 150*time.Millisecond {
		t.Errorf("first event arrived at %v; proxy appears to buffer (want < 150ms)", firstAt)
	}

	// 1b. The gateway must have swapped in the backend's real credential
	// (an API key here → x-api-key) and dropped the inbound selector.
	if gotUpstreamKey != realCred {
		t.Errorf("upstream x-api-key = %q, want %q", gotUpstreamKey, realCred)
	}
	if gotUpstreamAuth != "" {
		t.Errorf("upstream Authorization = %q, want empty (selector must not reach upstream)", gotUpstreamAuth)
	}

	// 2. Quota snapshot readable via /_gateway/quota?backend=auto, filed
	// under the active member's quota key with its nick surfaced.
	quotaResp, err := http.Get(gw.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("quota get: %v", err)
	}
	defer quotaResp.Body.Close()
	if quotaResp.StatusCode != http.StatusOK {
		t.Fatalf("quota status = %d, want 200", quotaResp.StatusCode)
	}
	var view poolView
	if err := json.NewDecoder(quotaResp.Body).Decode(&view); err != nil {
		t.Fatalf("decode quota: %v", err)
	}
	if view.ActiveBackend != "test-backend" {
		t.Errorf("active_backend = %q, want test-backend", view.ActiveBackend)
	}
	if view.Backend != "test-backend" {
		t.Errorf("backend = %q, want test-backend (quota key is the nick alone)", view.Backend)
	}
	if view.UnifiedStatus != "allowed" {
		t.Errorf("unified_status = %q, want allowed", view.UnifiedStatus)
	}
	if view.Unified5hUtilization == nil || *view.Unified5hUtilization != 0.25 {
		t.Errorf("unified_5h_utilization = %v, want 0.25", view.Unified5hUtilization)
	}
	if view.Unified5hReset == nil || !view.Unified5hReset.Equal(time.Unix(1781352600, 0).UTC()) {
		t.Errorf("unified_5h_reset = %v, want %v", view.Unified5hReset, time.Unix(1781352600, 0).UTC())
	}
	if view.Unified7dUtilization == nil || *view.Unified7dUtilization != 0.07 {
		t.Errorf("unified_7d_utilization = %v, want 0.07", view.Unified7dUtilization)
	}
	if view.OrgID != "org_test123" {
		t.Errorf("org_id = %q, want org_test123", view.OrgID)
	}
	if view.AsOf.IsZero() {
		t.Errorf("as_of is zero; gateway should stamp it")
	}

	// 3. Health endpoint.
	healthResp, err := http.Get(gw.URL + "/_gateway/health")
	if err != nil {
		t.Fatalf("health get: %v", err)
	}
	defer healthResp.Body.Close()
	if healthResp.StatusCode != http.StatusOK {
		t.Fatalf("health status = %d, want 200", healthResp.StatusCode)
	}
	if ct := healthResp.Header.Get("Content-Type"); ct != "application/json" {
		t.Errorf("health content-type = %q, want application/json", ct)
	}
	body, err := io.ReadAll(healthResp.Body)
	if err != nil {
		t.Fatalf("health read: %v", err)
	}
	if got := strings.TrimSpace(string(body)); got != `{"status":"ok","version":"dev"}` {
		t.Errorf("health body = %q, want {\"status\":\"ok\",\"version\":\"dev\"}", got)
	}

	// 4. Stop capturing stderr and assert nothing leaked.
	w.Close()
	<-logDone
	logs := logBuf.String()
	for _, banned := range []string{
		"prompt-body-should-not-leak",
		"client-supplied-attacker-key",
		realCred,
	} {
		if strings.Contains(logs, banned) {
			t.Errorf("stderr leaked %q\nlogs: %s", banned, logs)
		}
	}
}

// TestIntegration_autoFailover drives the full wired stack: a request to a
// pool whose first member's upstream 429s comes back to the client as a
// 503 (switchable), the sticky pointer advances, and the client's retry
// lands on the healthy member and succeeds. The upstream 429s the first
// distinct credential it sees so the test does not depend on a configured
// member nick. It also confirms the quota view follows the switch.
func TestIntegration_autoFailover(t *testing.T) {
	var mu sync.Mutex
	firstKey := ""
	upstream := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		key := r.Header.Get("x-api-key")
		mu.Lock()
		if firstKey == "" {
			firstKey = key
		}
		is429 := key == firstKey
		mu.Unlock()
		if is429 {
			w.Header().Set("anthropic-ratelimit-unified-status", "rejected")
			w.Header().Set("anthropic-ratelimit-unified-5h-utilization", "1.0")
			w.Header().Set("anthropic-ratelimit-unified-reset", fmt.Sprintf("%d", time.Now().Add(time.Hour).Unix()))
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = w.Write([]byte(`{"type":"error","error":{"type":"rate_limit_error"}}`))
			return
		}
		w.Header().Set("anthropic-ratelimit-unified-status", "allowed")
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	upSrv := httptest.NewServer(upstream)
	t.Cleanup(upSrv.Close)

	// Two API-key members in pool "auto".
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_A", "sk-ant-api-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_B", "sk-ant-api-b")
	registry, err := backend.Load(upSrv.URL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	store := quota.NewStore()
	proxyHandler, err := proxy.New(mkObserver(store), pools.ModifyResponse)
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/quota", quotaHandler(store, pools, nil))
	mux.Handle("/", backend.Middleware(pools, proxyHandler))
	gw := httptest.NewServer(logging.Middleware(mux))
	t.Cleanup(gw.Close)

	autoPost := func() *http.Response {
		req, _ := http.NewRequest(http.MethodPost, gw.URL+"/v1/messages", strings.NewReader("{}"))
		req.Header.Set("Authorization", "Bearer auto")
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("do: %v", err)
		}
		return resp
	}

	// 1. First request hits the start member → upstream 429 → client 503.
	resp1 := autoPost()
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("first auto request status=%d, want 503 (switchable)", resp1.StatusCode)
	}
	if ra := resp1.Header.Get("Retry-After"); ra == "" {
		t.Errorf("503 missing Retry-After")
	}
	if cur, _ := pools.Current("auto"); cur.Nick == "" {
		t.Fatal("no active backend after switch")
	}

	// 2. The client's retry lands on the healthy member and succeeds.
	resp2 := autoPost()
	body, _ := io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusOK {
		t.Fatalf("retry status=%d, want 200 on the switched backend", resp2.StatusCode)
	}
	if !strings.Contains(string(body), `"ok":true`) {
		t.Errorf("retry body=%q, want upstream success payload", body)
	}

	// 3. The quota view follows the switch: active_backend names the
	// current member, which is the one that served the 200.
	qResp, err := http.Get(gw.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("quota get: %v", err)
	}
	defer qResp.Body.Close()
	var qview poolView
	if err := json.NewDecoder(qResp.Body).Decode(&qview); err != nil {
		t.Fatalf("decode quota: %v", err)
	}
	cur, _ := pools.Current("auto")
	if qview.ActiveBackend != cur.Nick {
		t.Errorf("active_backend=%q, want %q (the switched-to member)", qview.ActiveBackend, cur.Nick)
	}
	if qview.ActiveBackend != "acct-a" && qview.ActiveBackend != "acct-b" {
		t.Errorf("active_backend=%q, want one of the configured nicks", qview.ActiveBackend)
	}
}

// TestQuotaHandler_poolViewAddsActiveBackend proves the quota endpoint's
// pool path returns the active member's snapshot with an active_backend
// field naming it — so a consumer asking for a pool needs zero knowledge
// of pool membership.
func TestQuotaHandler_poolViewAddsActiveBackend(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_ONE", "sk-ant-oat-one")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard) // single member → deterministic

	store := quota.NewStore()
	util := 0.42
	store.Put("acct-one", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &util})

	srv := httptest.NewServer(quotaHandler(store, pools, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}

	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["active_backend"] != "acct-one" {
		t.Errorf("active_backend=%v, want acct-one", got["active_backend"])
	}
	if got["backend"] != "acct-one" {
		t.Errorf("backend=%v, want acct-one (quota key is the nick alone)", got["backend"])
	}
	if got["unified_status"] != "allowed" {
		t.Errorf("unified_status=%v, want allowed", got["unified_status"])
	}
	if got["unified_5h_utilization"] != 0.42 {
		t.Errorf("unified_5h_utilization=%v, want 0.42", got["unified_5h_utilization"])
	}

	// The pool query is case-insensitive, matching the routing path.
	upper, err := http.Get(srv.URL + "/_gateway/quota?backend=AUTO")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer upper.Body.Close()
	var gotUpper map[string]any
	if err := json.NewDecoder(upper.Body).Decode(&gotUpper); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if gotUpper["active_backend"] != "acct-one" {
		t.Errorf("?backend=AUTO active_backend=%v, want acct-one (case-insensitive)", gotUpper["active_backend"])
	}
}

// TestQuotaHandler_workerViewUsesRecordedAffinity proves the worker query
// reads the existing routing observation without turning the display endpoint
// into a routing operation. It covers the sticky, assigned-worker, unknown,
// invalid, concurrency-one, and unknown-pool fallbacks in one HTTP surface.
func TestQuotaHandler_workerViewUsesRecordedAffinity(t *testing.T) {
	concurrencyTwo := 2
	concurrencyOne := 1
	registry, err := backend.BuildFromSpec(backend.Spec{Pools: map[string]backend.PoolSpec{
		"auto": {
			Members: map[string]backend.MemberSpec{
				"a": {Credential: "cred-a"},
				"b": {Credential: "cred-b"},
			},
			Concurrency: &concurrencyTwo,
		},
		"single": {
			Members:     map[string]backend.MemberSpec{"single-a": {Credential: "cred-single"}},
			Concurrency: &concurrencyOne,
		},
	}}, "https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.BuildFromSpec: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	if got, _, ok, exhausted := pools.RouteWorker("auto", "worker-a"); !ok || exhausted || got.Nick != "a" {
		t.Fatalf("worker-a route = %+v ok=%v exhausted=%v, want a/true/false", got, ok, exhausted)
	}
	if got, _, ok, exhausted := pools.RouteWorker("auto", "worker-w"); !ok || exhausted || got.Nick != "b" {
		t.Fatalf("worker-w route = %+v ok=%v exhausted=%v, want b/true/false", got, ok, exhausted)
	}

	store := quota.NewStore()
	aUtil, bUtil := 0.1, 0.8
	store.Put("a", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &aUtil})
	store.Put("b", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &bUtil})
	store.Put("single-a", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &aUtil})

	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/quota", quotaHandler(store, pools, nil))
	mux.HandleFunc("/_gateway/pool", poolHandler(store, pools, nil))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	stateBeforeReads := pools.PersistState()["auto"].WorkerAffinity
	getView := func(query string) poolView {
		t.Helper()
		resp, err := http.Get(srv.URL + "/_gateway/quota?" + query)
		if err != nil {
			t.Fatalf("quota GET %q: %v", query, err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("quota GET %q status=%d, want 200", query, resp.StatusCode)
		}
		var view poolView
		if err := json.NewDecoder(resp.Body).Decode(&view); err != nil {
			t.Fatalf("decode quota %q: %v", query, err)
		}
		return view
	}

	sticky := getView("backend=auto")
	if sticky.ActiveBackend != "a" || sticky.Backend != "a" {
		t.Fatalf("sticky view = %+v, want member a", sticky)
	}
	if sticky.Unified5hUtilization == nil || *sticky.Unified5hUtilization != aUtil {
		t.Errorf("sticky utilization = %v, want %v", sticky.Unified5hUtilization, aUtil)
	}

	worker := getView("backend=auto&worker=worker-w")
	if worker.ActiveBackend != "b" || worker.Backend != "b" {
		t.Fatalf("worker view = %+v, want member b", worker)
	}
	if worker.Unified5hUtilization == nil || *worker.Unified5hUtilization != bUtil {
		t.Errorf("worker utilization = %v, want %v", worker.Unified5hUtilization, bUtil)
	}

	unknown := getView("backend=auto&worker=never-seen-w")
	if unknown.ActiveBackend != "a" || unknown.Backend != "a" {
		t.Errorf("unknown-worker view = %+v, want sticky member a", unknown)
	}
	invalid := getView("backend=auto&worker=%2F")
	if invalid.ActiveBackend != "a" || invalid.Backend != "a" {
		t.Errorf("invalid-worker view = %+v, want sticky member a", invalid)
	}
	single := getView("backend=single&worker=worker-single")
	if single.ActiveBackend != "single-a" || single.Backend != "single-a" {
		t.Errorf("concurrency-one view = %+v, want sticky member single-a", single)
	}

	unknownPoolResp, err := http.Get(srv.URL + "/_gateway/quota?backend=missing&worker=worker-w")
	if err != nil {
		t.Fatalf("unknown-pool quota GET: %v", err)
	}
	var unknownPool map[string]any
	if err := json.NewDecoder(unknownPoolResp.Body).Decode(&unknownPool); err != nil {
		t.Fatalf("decode unknown-pool quota: %v", err)
	}
	unknownPoolResp.Body.Close()
	if unknownPoolResp.StatusCode != http.StatusOK {
		t.Errorf("unknown-pool status=%d, want 200", unknownPoolResp.StatusCode)
	}
	if _, ok := unknownPool["active_backend"]; ok {
		t.Errorf("unknown-pool view has active_backend: %v", unknownPool)
	}

	stateAfterReads := pools.PersistState()["auto"].WorkerAffinity
	if !reflect.DeepEqual(stateAfterReads, stateBeforeReads) {
		t.Errorf("quota reads changed persisted affinity: before=%v after=%v", stateBeforeReads, stateAfterReads)
	}
	poolResp, err := http.Get(srv.URL + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatalf("pool status GET: %v", err)
	}
	defer poolResp.Body.Close()
	if poolResp.StatusCode != http.StatusOK {
		t.Fatalf("pool status GET status=%d, want 200", poolResp.StatusCode)
	}
	var status auto.PoolStatus
	if err := json.NewDecoder(poolResp.Body).Decode(&status); err != nil {
		t.Fatalf("decode pool status: %v", err)
	}
	for _, member := range status.Members {
		for _, worker := range member.Workers {
			if worker == "never-seen-w" {
				t.Errorf("unknown worker appeared in pool status: %+v", status)
			}
		}
	}
}

// TestQuotaHandler_unknownPoolEmptySnapshot proves an unknown pool (or a
// missing param) returns 200 with an empty snapshot rather than an error.
func TestQuotaHandler_unknownPoolEmptySnapshot(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-oat-a")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	srv := httptest.NewServer(quotaHandler(quota.NewStore(), pools, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/quota?backend=nope")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["unified_status"] != nil {
		t.Errorf("unknown pool returned quota data: %v", got)
	}
	if _, hasActive := got["active_backend"]; hasActive {
		t.Errorf("unknown pool view should not carry active_backend: %v", got)
	}
}

// TestHealthHandler_methodGuard pins the GET-only contract on
// /_gateway/health: GET works, other verbs get 405 + Allow: GET.
func TestHealthHandler_methodGuard(t *testing.T) {
	srv := httptest.NewServer(healthHandler(configfile.PersistenceState{}, nil))
	defer srv.Close()

	getResp, err := http.Get(srv.URL + "/_gateway/health")
	if err != nil {
		t.Fatalf("health GET: %v", err)
	}
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("health GET status = %d, want 200", getResp.StatusCode)
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions} {
		req, err := http.NewRequest(method, srv.URL+"/_gateway/health", nil)
		if err != nil {
			t.Fatalf("NewRequest %s: %v", method, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != http.MethodGet {
			t.Errorf("%s Allow header = %q, want %q", method, allow, http.MethodGet)
		}
		resp.Body.Close()
	}
}

// /_gateway/quota: GET works, other verbs get 405 + Allow: GET — mirrors the
// health guard so the documented Allow contract is enforced for both
// gateway endpoints.
func TestQuotaHandler_methodGuard(t *testing.T) {
	srv := httptest.NewServer(quotaHandler(quota.NewStore(), nil, nil))
	defer srv.Close()

	getResp, err := http.Get(srv.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("quota GET: %v", err)
	}
	getResp.Body.Close()
	if getResp.StatusCode != http.StatusOK {
		t.Fatalf("quota GET status = %d, want 200", getResp.StatusCode)
	}

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete, http.MethodOptions} {
		req, err := http.NewRequest(method, srv.URL+"/_gateway/quota", nil)
		if err != nil {
			t.Fatalf("NewRequest %s: %v", method, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s status = %d, want 405", method, resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != http.MethodGet {
			t.Errorf("%s Allow header = %q, want %q", method, allow, http.MethodGet)
		}
		resp.Body.Close()
	}
}

// TestPoolHandler_singlePool verifies /_gateway/pool?pool=<name> returns the
// single-pool JSON shape with correct status values.
func TestPoolHandler_singlePool(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_ONE", "sk-ant-oat-one")
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_TWO", "sk-ant-oat-two")
	t.Setenv("AQG_POOL_AUTO_CONCURRENCY", "1")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	store := quota.NewStore()
	util := 0.9
	store.Put("auto/acct-one", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &util})
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv := httptest.NewServer(poolHandler(store, pools, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}

	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["pool"] != "auto" {
		t.Errorf("pool=%v, want auto", got["pool"])
	}
	if got["active"] == "" {
		t.Error("active field is empty")
	}
	members, ok := got["members"].([]any)
	if !ok || len(members) == 0 {
		t.Fatalf("members=%v, want non-empty array", got["members"])
	}
	activeNick, _ := got["active"].(string)
	if activeNick == "" {
		t.Fatal("active field is empty")
	}
	foundActive := false
	for _, m := range members {
		mm := m.(map[string]any)
		nick := mm["nick"].(string)
		if nick == activeNick {
			foundActive = true
			if mm["status"] != "serving" {
				t.Errorf("member %q status=%v, want serving", nick, mm["status"])
			}
			if mm["in_window"] != false {
				t.Errorf("member %q in_window=%v at concurrency 1, want false", nick, mm["in_window"])
			}
			if _, hasWorkers := mm["workers"]; hasWorkers {
				t.Errorf("member %q has workers at concurrency 1: %v", nick, mm["workers"])
			}
		}
		// exhausted_until must be present in the JSON (null or a string), not absent.
		if _, hasKey := mm["exhausted_until"]; !hasKey {
			t.Errorf("member %q missing exhausted_until key", nick)
		}
	}
	if !foundActive {
		t.Errorf("active member %q not found in members list", activeNick)
	}
}

func TestPoolHandler_authCredentialRecoveryReportsServing(t *testing.T) {
	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_AUTO_BACKEND_SOLO", "sk-ant-oat-solo")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	b, ok := registry.ResolveIn("auto", "solo")
	if !ok {
		t.Fatal("solo backend missing")
	}
	rejected := &http.Response{
		StatusCode: http.StatusUnauthorized,
		Header:     make(http.Header),
		Request:    httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(backend.WithBackend(context.Background(), b)),
		Body:       io.NopCloser(strings.NewReader("auth rejected")),
	}
	if err := pools.ModifyResponse(rejected); err != nil {
		t.Fatalf("ModifyResponse 401: %v", err)
	}
	if got, _, ok, exhausted := pools.Route("auto"); !ok || exhausted || got.Nick != "solo" {
		t.Fatalf("Route after auth park=%q ok=%v exhausted=%v, want solo/true/false", got.Nick, ok, exhausted)
	}
	recovered := &http.Response{
		StatusCode: http.StatusOK,
		Header:     make(http.Header),
		Request:    httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(backend.WithBackend(context.Background(), b)),
		Body:       io.NopCloser(strings.NewReader("ok")),
	}
	if err := pools.ModifyResponse(recovered); err != nil {
		t.Fatalf("ModifyResponse 200: %v", err)
	}

	srv := httptest.NewServer(poolHandler(quota.NewStore(), pools, nil))
	t.Cleanup(srv.Close)
	resp, err := http.Get(srv.URL + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatalf("GET /_gateway/pool: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("GET /_gateway/pool status=%d, want 200", resp.StatusCode)
	}
	var got struct {
		Members []auto.MemberStatus `json:"members"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode pool status: %v", err)
	}
	if len(got.Members) != 1 {
		t.Fatalf("members=%+v, want the single solo member", got.Members)
	}
	member := got.Members[0]
	if member.Nick != "solo" || member.Status != "serving" || member.Parked || member.ExhaustedUntil != nil {
		t.Errorf("GET /_gateway/pool member=%+v, want solo serving, unparked, exhausted_until null", member)
	}
}

// TestPoolHandler_allPools verifies /_gateway/pool (no param) returns an array.
func TestPoolHandler_allPools(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_B", "sk-ant-b")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv := httptest.NewServer(poolHandler(quota.NewStore(), pools, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/pool")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var got []any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if len(got) == 0 {
		t.Fatal("expected at least one pool in response")
	}
	// Find the "auto" pool in the response (there may be more in an env with
	// live credentials set, matching the pattern of existing tests).
	var found bool
	for _, p := range got {
		if pm, ok := p.(map[string]any); ok && pm["pool"] == "auto" {
			found = true
			if _, hasMem := pm["members"]; !hasMem {
				t.Error("auto pool entry missing members field")
			}
			break
		}
	}
	if !found {
		t.Errorf("auto pool not found in response: %v", got)
	}
}

func TestPoolAndConfigEndpointsShareServingStatus(t *testing.T) {
	scrubPoolEnv(t)
	for _, nick := range []string{"a", "b", "c", "d"} {
		t.Setenv("AQG_POOL_AUTO_BACKEND_"+strings.ToUpper(nick), "sk-ant-"+nick)
	}
	t.Setenv("AQG_POOL_AUTO_PRIORITY", "a,b,c,d")
	t.Setenv("AQG_POOL_AUTO_CONCURRENCY", "3")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	for _, route := range []struct{ worker, nick string }{
		{worker: "worker-a", nick: "a"},
		{worker: "worker-b", nick: "b"},
		{worker: "worker-c", nick: "c"},
	} {
		if member, _, ok, exhausted := pools.RouteWorker("auto", route.worker); !ok || exhausted || member.Nick != route.nick {
			t.Fatalf("RouteWorker(%s) = %q ok=%v exhausted=%v, want %s", route.worker, member.Nick, ok, exhausted, route.nick)
		}
	}
	if code, err := pools.SetConcurrency("auto", 2); code != http.StatusOK || err != nil {
		t.Fatalf("SetConcurrency(2): status=%d err=%v", code, err)
	}

	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/pool", poolHandler(quota.NewStore(), pools, nil))
	mux.HandleFunc("/_gateway/config", configHandler(pools, configfile.PersistenceState{}))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)

	poolResp, err := http.Get(srv.URL + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatalf("GET /_gateway/pool: %v", err)
	}
	defer poolResp.Body.Close()
	if poolResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /_gateway/pool status=%d, want 200", poolResp.StatusCode)
	}
	var poolView struct {
		Active  string              `json:"active"`
		Members []auto.MemberStatus `json:"members"`
	}
	if err := json.NewDecoder(poolResp.Body).Decode(&poolView); err != nil {
		t.Fatalf("decode /_gateway/pool: %v", err)
	}
	if current, ok := pools.Current("auto"); !ok || poolView.Active != current.Nick {
		t.Fatalf("pool active=%q current=%+v ok=%v, want global sticky nick", poolView.Active, current, ok)
	}
	if poolView.Active != "a" {
		t.Fatalf("pool active=%q, want priority-anchored sticky nick a", poolView.Active)
	}

	configResp, err := http.Get(srv.URL + "/_gateway/config")
	if err != nil {
		t.Fatalf("GET /_gateway/config: %v", err)
	}
	defer configResp.Body.Close()
	if configResp.StatusCode != http.StatusOK {
		t.Fatalf("GET /_gateway/config status=%d, want 200", configResp.StatusCode)
	}
	var configViews []auto.PoolConfigView
	if err := json.NewDecoder(configResp.Body).Decode(&configViews); err != nil {
		t.Fatalf("decode /_gateway/config: %v", err)
	}
	var configMembers []auto.PoolMemberConfigView
	for _, view := range configViews {
		if view.Pool == "auto" {
			configMembers = view.Members
		}
	}
	if len(configMembers) != len(poolView.Members) {
		t.Fatalf("config members=%d, pool members=%d", len(configMembers), len(poolView.Members))
	}

	configStatus := make(map[string]string, len(configMembers))
	for _, member := range configMembers {
		configStatus[member.Nick] = member.Status
	}
	var pendingFound bool
	var inWindowWorkerFound bool
	poolStatusByNick := make(map[string]auto.MemberStatus, len(poolView.Members))
	wantStatus := map[string]string{"a": "serving", "b": "serving", "c": "idle", "d": "idle"}
	wantInWindow := map[string]bool{"a": true, "b": true, "c": false, "d": false}
	wantWorkers := map[string]string{"a": "worker-a", "b": "worker-b", "c": "worker-c", "d": ""}
	for _, member := range poolView.Members {
		poolStatusByNick[member.Nick] = member
		if member.Status != wantStatus[member.Nick] {
			t.Errorf("member %s status=%q, want %q", member.Nick, member.Status, wantStatus[member.Nick])
		}
		if member.InWindow != wantInWindow[member.Nick] {
			t.Errorf("member %s in_window=%v, want %v", member.Nick, member.InWindow, wantInWindow[member.Nick])
		}
		if got := strings.Join(member.Workers, ","); got != wantWorkers[member.Nick] {
			t.Errorf("member %s workers=%q, want %q", member.Nick, got, wantWorkers[member.Nick])
		}
		if configStatus[member.Nick] != member.Status {
			t.Errorf("member %s: config status=%q, pool status=%q", member.Nick, configStatus[member.Nick], member.Status)
		}
		if member.Nick != poolView.Active && !member.InWindow && len(member.Workers) > 0 {
			pendingFound = true
			if member.Status != "idle" {
				t.Errorf("pending member %s status=%q, want idle", member.Nick, member.Status)
			}
		}
		if member.InWindow && len(member.Workers) > 0 && member.Nick != poolView.Active {
			inWindowWorkerFound = true
			if member.Status != "serving" {
				t.Errorf("in-window worker member %s status=%q, want serving", member.Nick, member.Status)
			}
		}
	}
	if !pendingFound {
		t.Fatalf("pool response has no stale worker assignment: %+v", poolView.Members)
	}
	if !inWindowWorkerFound {
		t.Fatalf("pool response has no non-sticky in-window worker assignment: %+v", poolView.Members)
	}
	if got := poolStatusByNick[poolView.Active].Status; got != "serving" {
		t.Errorf("global sticky member %s status=%q, want serving", poolView.Active, got)
	}
}

// TestPoolHandler_unknownPool verifies /_gateway/pool?pool=<unknown> returns 404.
func TestPoolHandler_unknownPool(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-a")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv := httptest.NewServer(poolHandler(quota.NewStore(), pools, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/pool?pool=nonexistent")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Fatalf("status=%d, want 404", resp.StatusCode)
	}
}

// TestPoolHandler_methodGuard verifies non-GET returns 405 with Allow: GET.
func TestPoolHandler_methodGuard(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-a")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv := httptest.NewServer(poolHandler(quota.NewStore(), pools, nil))
	t.Cleanup(srv.Close)

	for _, method := range []string{http.MethodPost, http.MethodPut, http.MethodDelete} {
		req, err := http.NewRequest(method, srv.URL+"/_gateway/pool", nil)
		if err != nil {
			t.Fatalf("NewRequest %s: %v", method, err)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatalf("%s: %v", method, err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusMethodNotAllowed {
			t.Errorf("%s status=%d, want 405", method, resp.StatusCode)
		}
		if allow := resp.Header.Get("Allow"); allow != http.MethodGet {
			t.Errorf("%s Allow=%q, want GET", method, allow)
		}
	}
}

// livenessClock is a poller-compatible injectable clock used by the
// handler-level AC9 tests. The poller reads it via its `now` field
// when Status() / HealthSummary() compute staleness.
type livenessClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *livenessClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *livenessClock) Advance(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

// seededPoller builds a poller whose current() resolves to a tracked
// z.ai-shaped backend. The test can call pollAll() to record a success
// or a failure (use a failing handler on the httptest server), then
// advance the clock to drive the staleness verdict.
func seededPoller(t *testing.T, clk *livenessClock, failNext *atomic.Bool) (*poller.Poller, *httptest.Server) {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if failNext != nil && failNext.Load() {
			http.Error(w, "down", http.StatusInternalServerError)
			return
		}
		fmt.Fprint(w, `{"data":{"limits":[{"type":"TOKENS_LIMIT","percentage":10,"nextResetTime":1}]}}`)
	}))
	t.Cleanup(srv.Close)
	b := backend.Backend{Pool: "chn", Nick: "key-a", Credential: "zkey", BaseURL: srv.URL}
	poller.WithTestProviderForTest(t, srv.URL,
		poller.HostURLForTest("/api/monitor/usage/quota/limit"),
		poller.RawAuthForTest, poller.ParseZhipuForTest)
	p := poller.New([]string{"chn"}, func(name string) (backend.Backend, bool) {
		if name != "chn" {
			return backend.Backend{}, false
		}
		return b, true
	}, nil, quota.NewStore(), srv.Client(), time.Hour, clk.Now, io.Discard)
	return p, srv
}

// TestPoolHandler_pollerField_omittedForAnthropic pins AC2: an
// Anthropic-only pool carries no `poller` key at all (not
// "poller":null). The handler is given a non-nil poller, but the pool
// is untracked so the field is absent.
func TestPoolHandler_pollerField_omittedForAnthropic(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_ONE", "sk-ant-oat-one")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	p, _ := seededPoller(t, clk, nil)

	srv := httptest.NewServer(poolHandler(quota.NewStore(), pools, p))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if _, has := got["poller"]; has {
		t.Errorf("Anthropic-only pool carries `poller` key (value: %v); want absent", got["poller"])
	}
}

// TestPoolHandler_pollerField_staleAfterFailure drives the issue's
// central case: success, then failure, then advance the clock past the
// threshold. The pool's `poller` block reports the failure detail and
// the stale verdict; the handler keeps it present because the pool is
// tracked.
func TestPoolHandler_pollerField_staleAfterFailure(t *testing.T) {
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	var failNext atomic.Bool
	p, srv := seededPoller(t, clk, &failNext)
	// Seed success.
	p.PollAllForTest(context.Background())

	// Flip the server to failing and drive one failure.
	clk.Advance(30 * time.Second)
	failNext.Store(true)
	p.PollAllForTest(context.Background())

	// Advance past the threshold (StaleAfterIntervals × 1h = 3h).
	clk.Advance(3 * time.Hour)

	// Register a tracked "chn" pool by hand for the handler. The
	// BuildFromSpec path avoids reading ambient AQG_POOL_* env vars
	// (backend.Load would fail in a clean env without them); the test
	// is therefore self-contained and survives CI's bare env.
	spec := backend.Spec{Pools: map[string]backend.PoolSpec{
		"chn": {Members: map[string]backend.MemberSpec{"key-a": {Credential: "zkey"}}},
	}}
	registry, err := backend.BuildFromSpec(spec, srv.URL)
	if err != nil {
		t.Fatalf("BuildFromSpec: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv2 := httptest.NewServer(poolHandler(quota.NewStore(), pools, p))
	t.Cleanup(srv2.Close)

	resp, err := http.Get(srv2.URL + "/_gateway/pool?pool=chn")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	pollerBlock, has := got["poller"]
	if !has {
		t.Fatalf("tracked-but-failing pool carries no `poller` block; got %v", got)
	}
	pm := pollerBlock.(map[string]any)
	if cf, _ := pm["consecutive_failures"].(float64); cf != 1 {
		t.Errorf("consecutive_failures = %v; want 1", pm["consecutive_failures"])
	}
	if pm["last_error"] == nil || pm["last_error"] == "" {
		t.Errorf("last_error empty after a failure; got %v", pm["last_error"])
	}
	if st, _ := pm["stale"].(bool); !st {
		t.Errorf("stale = false after threshold; want true")
	}
}

// TestHealthHandler_pollerHealth_stale covers AC3: the additive
// `poller_health:"stale"` field appears on the wire when at least one
// tracked pool is stale, and is absent (omitted) otherwise. Status
// stays 200 in every case.
func TestHealthHandler_pollerHealth_stale(t *testing.T) {
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	var failNext atomic.Bool
	p, _ := seededPoller(t, clk, &failNext)

	// Healthy at first.
	srv := httptest.NewServer(healthHandler(configfile.PersistenceState{}, p))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/health")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(body, []byte(`"status":"ok"`)) {
		t.Errorf("body = %s; want status:ok", body)
	}
	if bytes.Contains(body, []byte(`poller_health`)) {
		t.Errorf("healthy body contains poller_health; want absent (got %s)", body)
	}

	// Drive success, then failure, then advance past threshold.
	p.PollAllForTest(context.Background())
	clk.Advance(30 * time.Second)
	failNext.Store(true)
	p.PollAllForTest(context.Background())
	clk.Advance(3 * time.Hour)

	resp, err = http.Get(srv.URL + "/_gateway/health")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("stale status=%d, want 200", resp.StatusCode)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if !bytes.Contains(body, []byte(`"poller_health":"stale"`)) {
		t.Errorf("stale body missing poller_health:stale; got %s", body)
	}
}

// TestHealthHandler_pollerHealth_followsPoolChanges pins issue #397 on the wire
// against the real pool registry: renaming a polled pool, removing it, then
// removing the last one each leave poller_health omitted past the threshold.
func TestHealthHandler_pollerHealth_followsPoolChanges(t *testing.T) {
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	_, upstream := seededPoller(t, clk, nil) // registers upstream as a tracked provider
	// Built from a spec, not the environment: this test polls every pool it
	// loads, so an ambient AQG_POOL_* would send real credentials upstream.
	registry, err := backend.BuildFromSpec(backend.Spec{Pools: map[string]backend.PoolSpec{
		"keep": {Members: map[string]backend.MemberSpec{"key-a": {Credential: "zkey-a"}}},
		"old":  {Members: map[string]backend.MemberSpec{"key-b": {Credential: "zkey-b"}}},
	}}, upstream.URL)
	if err != nil {
		t.Fatalf("BuildFromSpec: %v", err)
	}
	store := quota.NewStore()
	pools := auto.NewPools(registry, store, nil, io.Discard)
	p := poller.NewDynamic(pools.PoolNames, pools.PolledMembers, pools.MarkLocalSnapshot, store,
		upstream.Client(), time.Hour, clk.Now, io.Discard)
	srv := httptest.NewServer(healthHandler(configfile.PersistenceState{}, p))
	t.Cleanup(srv.Close)

	mustOK := func(status int, err error) {
		t.Helper()
		if status != http.StatusOK || err != nil {
			t.Fatalf("pool mutation: status=%d err=%v", status, err)
		}
	}
	// assertHealthy polls until the clock is past the stale threshold, then
	// reads the health body.
	assertHealthy := func(step string, wantPolled int) {
		t.Helper()
		for i := 0; i <= poller.StaleAfterIntervals; i++ {
			clk.Advance(time.Hour)
			p.PollAllForTest(context.Background())
		}
		if polled, _ := p.HealthSummary(); polled != wantPolled {
			t.Errorf("%s: polled = %d; want %d", step, polled, wantPolled)
		}
		resp, err := http.Get(srv.URL + "/_gateway/health")
		if err != nil {
			t.Fatalf("%s: get: %v", step, err)
		}
		defer resp.Body.Close()
		body, _ := io.ReadAll(resp.Body)
		if resp.StatusCode != http.StatusOK || bytes.Contains(body, []byte("poller_health")) {
			t.Errorf("%s: status=%d body=%s; want 200 without poller_health", step, resp.StatusCode, body)
		}
	}

	assertHealthy("before any change", 2)

	mustOK(pools.RenamePool("old", "new"))
	assertHealthy("after rename", 2)

	mustOK(pools.RemoveMember("new", "key-b"))
	mustOK(pools.RemovePool("new"))
	assertHealthy("after removal", 1)

	mustOK(pools.RemoveMember("keep", "key-a"))
	mustOK(pools.RemovePool("keep"))
	assertHealthy("after removing the last pool", 0)
}

// TestQuotaHandler_suppressesAsOfForNeverPolledTrackedPool pins AC5:
// a tracked pool whose first poll has not yet succeeded suppresses
// Snapshot.AsOf in the JSON view (Store.Get's read-time stamp is not
// data for that case). The `polled` field is absent because the pool
// is not yet in the poller's state map; the absence is meaningful —
// it is the AC5 "never polled" discriminator.
func TestQuotaHandler_suppressesAsOfForNeverPolledTrackedPool(t *testing.T) {
	// The poller below polls pool name "chn" and tracks it. We register
	// the matching z.ai-shaped backend in the auto registry under the
	// same name. Then quotaHandler("chn") sees a tracked never-polled
	// pool and must drop the read-time AsOf from its JSON.
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	var failNext atomic.Bool
	p, srv := seededPoller(t, clk, &failNext)

	// Build an auto registry that has a pool called "chn" whose active
	// member points at the test server's BaseURL.
	spec := backend.Spec{Pools: map[string]backend.PoolSpec{
		"chn": {Members: map[string]backend.MemberSpec{"key-a": {Credential: "zkey"}}},
	}}
	registry, err := backend.BuildFromSpec(spec, srv.URL)
	if err != nil {
		t.Fatalf("BuildFromSpec: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv2 := httptest.NewServer(quotaHandler(quota.NewStore(), pools, p))
	t.Cleanup(srv2.Close)

	resp, err := http.Get(srv2.URL + "/_gateway/quota?backend=chn")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status=%d, want 200", resp.StatusCode)
	}
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if asOf, has := got["as_of"]; has && asOf != nil && asOf != "" {
		t.Errorf("never-polled tracked pool carries as_of=%v; want absent or empty", asOf)
	}
}

// TestQuotaHandler_passesAsOfThroughForAnthropicPool pins the inverse
// of AC5: an untracked pool (Anthropic) carries the real AsOf through
// unchanged — the suppression logic does NOT apply to untracked pools.
func TestQuotaHandler_passesAsOfThroughForAnthropicPool(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_ACCT_ONE", "sk-ant-oat-one")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	// Poller with no tracked pools; the handler is given it but no
	// state entry exists for "auto".
	clk := &livenessClock{now: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)}
	var failNext atomic.Bool
	p, _ := seededPoller(t, clk, &failNext)

	store := quota.NewStore()
	util := 0.42
	store.Put("acct-one", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &util, AsOf: time.Date(2026, 6, 14, 12, 0, 0, 0, time.UTC)})

	srv := httptest.NewServer(quotaHandler(store, pools, p))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()
	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["as_of"] == nil || got["as_of"] == "" {
		t.Errorf("Anthropic pool as_of dropped; want preserved. got=%v", got)
	}
	if _, has := got["polled"]; has {
		t.Errorf("Anthropic pool carries `polled` key (value: %v); want absent (untracked)", got["polled"])
	}
}

// TestClearHandler_nickRouting verifies the per-nick clear routing on
// POST /_gateway/clear (issue #147): the nick query param, the guard that
// rejects a nick without a pool BEFORE the all-pools branch, unknown-pool 404,
// the un-parked no-op, and that the pool-level and all-pools paths are
// unchanged when no nick is given.
func TestClearHandler_nickRouting(t *testing.T) {
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_B", "sk-ant-b")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	srv := httptest.NewServer(clearHandler(pools))
	t.Cleanup(srv.Close)

	post := func(query string) (int, map[string]any) {
		resp, err := http.Post(srv.URL+"/_gateway/clear"+query, "", nil)
		if err != nil {
			t.Fatalf("post %q: %v", query, err)
		}
		defer resp.Body.Close()
		var body map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&body)
		return resp.StatusCode, body
	}

	// nick without pool must 400 — never fall through to the all-pools branch.
	if code, body := post("?nick=a"); code != http.StatusBadRequest {
		t.Errorf("nick without pool: status=%d body=%v, want 400", code, body)
	}

	// nick with unknown pool → 404 pool not found.
	if code, body := post("?pool=nope&nick=a"); code != http.StatusNotFound {
		t.Errorf("nick with unknown pool: status=%d body=%v, want 404", code, body)
	}

	// nick with known pool but no live park → 200 no-op, cleared:false.
	code, body := post("?pool=auto&nick=a")
	if code != http.StatusOK {
		t.Fatalf("per-nick clear: status=%d, want 200", code)
	}
	if body["pool"] != "auto" || body["nick"] != "a" {
		t.Errorf("per-nick clear body=%v, want pool=auto nick=a", body)
	}
	if cleared, _ := body["cleared"].(bool); cleared {
		t.Errorf("per-nick clear cleared=true, want false (nothing parked)")
	}

	// No nick: pool-level clear still returns the pool's cleared list shape.
	code, body = post("?pool=auto")
	if code != http.StatusOK {
		t.Fatalf("pool-level clear: status=%d, want 200", code)
	}
	if body["pool"] != "auto" {
		t.Errorf("pool-level clear pool=%v, want auto", body["pool"])
	}
	if _, hasNick := body["nick"]; hasNick {
		t.Errorf("pool-level clear unexpectedly carries nick=%v", body["nick"])
	}

	// No params: all-pools clear returns the cleared map under "cleared".
	code, body = post("")
	if code != http.StatusOK {
		t.Fatalf("all-pools clear: status=%d, want 200", code)
	}
	if _, ok := body["cleared"]; !ok {
		t.Errorf("all-pools clear missing cleared key, body=%v", body)
	}
}

// TestClearHandler_crossPoolRelease verifies the operator-visible surface of
// issue #254 AC12: clearing a credential-fatal park (401/403) from the pool
// that caught it reports, via the released_in field, every sibling pool the
// same clear also released the propagated park in.
func TestClearHandler_crossPoolRelease(t *testing.T) {
	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_A_BACKEND_CCZ", "cred-ccz")
	t.Setenv("AQG_POOL_A_BACKEND_A2", "cred-a2")
	t.Setenv("AQG_POOL_A_PRIORITY", "ccz")
	t.Setenv("AQG_POOL_B_BACKEND_CCZ", "cred-ccz")
	t.Setenv("AQG_POOL_B_BACKEND_B2", "cred-b2")
	t.Setenv("AQG_POOL_B_PRIORITY", "ccz")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	pools.SetCredentialProbe(func(context.Context, backend.Backend) auto.CredentialVerdict {
		return auto.CredentialRejected
	})

	bCCZinA, ok := registry.ResolveIn("a", "ccz")
	if !ok {
		t.Fatalf("ResolveIn(a, ccz) not found")
	}
	ctx := backend.WithBackend(context.Background(), bCCZinA)
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(ctx)
	resp := &http.Response{
		StatusCode: http.StatusUnauthorized,
		Header:     http.Header{},
		Request:    req,
		Body:       io.NopCloser(strings.NewReader(`{"type":"error","error":{"type":"authentication_error"}}`)),
	}
	if err := pools.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}

	srv := httptest.NewServer(clearHandler(pools))
	t.Cleanup(srv.Close)

	r, err := http.Post(srv.URL+"/_gateway/clear?pool=a&nick=ccz", "", nil)
	if err != nil {
		t.Fatalf("post: %v", err)
	}
	defer r.Body.Close()
	var body map[string]any
	if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if r.StatusCode != http.StatusOK {
		t.Fatalf("clear: status=%d body=%v", r.StatusCode, body)
	}
	if cleared, _ := body["cleared"].(bool); !cleared {
		t.Fatalf("clear cleared=%v, want true", body["cleared"])
	}
	releasedRaw, ok := body["released_in"]
	if !ok {
		t.Fatalf("response missing released_in, body=%v", body)
	}
	released, ok := releasedRaw.([]any)
	if !ok || len(released) != 1 || released[0] != "b" {
		t.Fatalf(`released_in=%v, want ["b"]`, releasedRaw)
	}
}

// TestPersist_roundTrip verifies that persisted state survives a simulated
// restart: write state to a file, reload it, and confirm sticky + snapshots
// are restored.
func TestPersist_roundTrip(t *testing.T) {
	dir := t.TempDir()
	stateFile := dir + "/state.json"

	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_AUTO_BACKEND_CCW", "sk-ant-ccw")
	t.Setenv("AQG_POOL_AUTO_BACKEND_CCH", "sk-ant-cch")
	registry, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	store := quota.NewStore()
	util5h := 0.55
	store.Put("ccw", quota.Snapshot{UnifiedStatus: "allowed", Unified5hUtilization: &util5h})
	pools := auto.NewPools(registry, nil, nil, io.Discard)

	// Build and write persisted state with ccw as sticky.
	ps := persist.GatewayState{
		Pools:     pools.PersistState(),
		Snapshots: store.Snapshot(),
	}
	if poolState, ok := ps.Pools["auto"]; ok {
		poolState.Sticky = "ccw"
		ps.Pools["auto"] = poolState
	}
	data, err := json.Marshal(ps)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(stateFile, data, 0600); err != nil {
		t.Fatalf("write state: %v", err)
	}

	// Simulate restart: load state, restore into fresh pools.
	loaded, err := persist.Load(stateFile)
	if err != nil {
		t.Fatalf("persist.Load: %v", err)
	}
	store2 := quota.NewStore()
	for key, snap := range loaded.Snapshots {
		store2.Put(key, snap)
	}
	pools2 := auto.NewPools(registry, store2, nil, io.Discard)
	pools2.LoadPersistState(loaded.Pools)

	srv := httptest.NewServer(quotaHandler(store2, pools2, nil))
	t.Cleanup(srv.Close)

	resp, err := http.Get(srv.URL + "/_gateway/quota?backend=auto")
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	defer resp.Body.Close()

	var got map[string]any
	if err := json.NewDecoder(resp.Body).Decode(&got); err != nil {
		t.Fatalf("decode: %v", err)
	}
	if got["active_backend"] != "ccw" {
		t.Errorf("active_backend=%v, want ccw (sticky should survive restart)", got["active_backend"])
	}
	if got["unified_5h_utilization"] != 0.55 {
		t.Errorf("unified_5h_utilization=%v, want 0.55 (snapshot should survive restart)", got["unified_5h_utilization"])
	}
}

// TestPersist_missingFileStartsFresh verifies that a missing state file is
// not an error and the gateway starts normally.
func TestPersist_missingFileStartsFresh(t *testing.T) {
	state, err := persist.Load("/tmp/does-not-exist-agq-test-state.json")
	if err != nil {
		t.Fatalf("Load missing file: want nil error, got %v", err)
	}
	if len(state.Pools) != 0 || len(state.Snapshots) != 0 {
		t.Errorf("expected empty state for missing file, got %+v", state)
	}
}

// TestPersist_corruptFileStartsFresh verifies an unparseable file logs and
// starts fresh rather than failing startup.
func TestPersist_corruptFileStartsFresh(t *testing.T) {
	dir := t.TempDir()
	stateFile := dir + "/corrupt.json"
	if err := os.WriteFile(stateFile, []byte("not json {{{"), 0600); err != nil {
		t.Fatalf("write: %v", err)
	}
	state, err := persist.Load(stateFile)
	if err != nil {
		t.Fatalf("Load corrupt file: want nil error, got %v", err)
	}
	if len(state.Pools) != 0 || len(state.Snapshots) != 0 {
		t.Errorf("expected empty state for corrupt file, got %+v", state)
	}
}

// migrateTestRegistry returns an env-declared Registry with a single pool
// "auto" containing the listed nicks, used by the migration unit tests.
func migrateTestRegistry(t *testing.T, nicks ...string) *backend.Registry {
	t.Helper()
	scrubPoolEnv(t)
	for _, n := range nicks {
		t.Setenv(backend.EnvPrefix+"AUTO_BACKEND_"+strings.ToUpper(n), "cred-"+n)
	}
	reg, err := backend.Load("https://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	return reg
}

// TestMigrateSnapshotKeys_oldFormatRewrites is the core #116 regression: a
// state file written under the pre-#115 "<pool>/<nick>" key shape must be
// rewritten to "<nick>" so the snapshot is reachable via Store.Get("<nick>")
// on restart. Without the migration, Store.Get returns the zero Snapshot
// until the next quota-bearing response lands (issue #116, Problem section).
func TestMigrateSnapshotKeys_oldFormatRewrites(t *testing.T) {
	reg := migrateTestRegistry(t, "ccw", "cch")
	util := 0.55
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"auto/ccw": {UnifiedStatus: "allowed", Unified5hUtilization: &util},
		},
	}

	migrated, dropped := migrateSnapshotKeys(state, reg)

	if got, want := len(migrated), 1; got != want {
		t.Fatalf("len(migrated) = %d, want %d (got %+v)", got, want, migrated)
	}
	if _, ok := migrated["ccw"]; !ok {
		t.Errorf("migrated map missing %q (got keys %v)", "ccw", keysOf(migrated))
	}
	if len(dropped) != 0 {
		t.Errorf("dropped = %v, want []", dropped)
	}
}

// TestMigrateSnapshotKeys_newFormatPassthrough proves the migration is
// idempotent: a state file already in the new shape is returned unchanged,
// so an upgrade-then-restart-then-restart sequence never disturbs the data.
func TestMigrateSnapshotKeys_newFormatPassthrough(t *testing.T) {
	reg := migrateTestRegistry(t, "ccw")
	util := 0.7
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"ccw": {UnifiedStatus: "allowed", Unified5hUtilization: &util},
		},
	}

	migrated, dropped := migrateSnapshotKeys(state, reg)

	if got, want := len(migrated), 1; got != want {
		t.Fatalf("len(migrated) = %d, want %d", got, want)
	}
	if _, ok := migrated["ccw"]; !ok {
		t.Errorf("migrated map missing %q (got keys %v)", "ccw", keysOf(migrated))
	}
	if len(dropped) != 0 {
		t.Errorf("dropped = %v, want []", dropped)
	}
}

// TestMigrateSnapshotKeys_orphanedOldKeyDropped proves the conservative drop:
// a key whose nick is not in any current pool (env-declared or runtime-added)
// is excluded from the migrated map and reported in the dropped list so the
// caller can log the loss for an operator audit. A kept-but-unreachable
// snapshot is a permanent orphan and would linger in the store across
// restarts (issue #116, Conclusion).
func TestMigrateSnapshotKeys_orphanedOldKeyDropped(t *testing.T) {
	reg := migrateTestRegistry(t, "ccw") // "orphan" not known
	util := 0.4
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"auto/orphan": {UnifiedStatus: "allowed", Unified5hUtilization: &util},
		},
	}

	migrated, dropped := migrateSnapshotKeys(state, reg)

	if len(migrated) != 0 {
		t.Errorf("migrated = %v, want empty (orphan nick has no current pool)", keysOf(migrated))
	}
	if len(dropped) != 1 || dropped[0] != "orphan" {
		t.Errorf("dropped = %v, want [orphan]", dropped)
	}
}

// TestMigrateSnapshotKeys_configMemberKnown proves a member present in the
// config registry is a known nick for snapshot migration. Under #198 every
// member — including former runtime-added ones — lives in the config file and
// is therefore in the registry, so its snapshot is never dropped.
func TestMigrateSnapshotKeys_configMemberKnown(t *testing.T) {
	reg := migrateTestRegistry(t, "cch", "ccw")
	util := 0.3
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"auto/ccw": {UnifiedStatus: "allowed", Unified5hUtilization: &util},
		},
	}

	migrated, dropped := migrateSnapshotKeys(state, reg)

	if _, ok := migrated["ccw"]; !ok {
		t.Errorf("migrated map missing %q (config member should be known; got keys %v)", "ccw", keysOf(migrated))
	}
	if len(dropped) != 0 {
		t.Errorf("dropped = %v, want [] (config nick is known)", dropped)
	}
}

// TestMigrateSnapshotKeys_oldAndNewCollide_prefersNew locks in the
// "prefer the new key" guarantee from issue #116's AC: when both an old-
// shape "<pool>/<nick>" key and a new-shape "<nick>" key exist for the
// same nick, the new-shape value wins. The two-pass rewrite implements
// this — Pass 2 (no-slash keys only) runs after Pass 1 and overwrites
// any collision.
func TestMigrateSnapshotKeys_oldAndNewCollide_prefersNew(t *testing.T) {
	reg := migrateTestRegistry(t, "ccw")
	oldUtil := 0.1
	newUtil := 0.9
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"auto/ccw": {UnifiedStatus: "allowed", Unified5hUtilization: &oldUtil},
			"ccw":      {UnifiedStatus: "allowed", Unified5hUtilization: &newUtil},
		},
	}

	migrated, dropped := migrateSnapshotKeys(state, reg)

	if len(migrated) != 1 {
		t.Fatalf("len(migrated) = %d, want 1 (one nick after collision merge); got %v", len(migrated), keysOf(migrated))
	}
	got := migrated["ccw"].Unified5hUtilization
	if got == nil || *got != newUtil {
		t.Errorf("migrated[ccw].Unified5hUtilization = %v, want %v (new key should win)", got, newUtil)
	}
	if len(dropped) != 0 {
		t.Errorf("dropped = %v, want []", dropped)
	}
}

// TestPersist_oldFormatKeysMigrateOnLoad is the integration regression: a
// state file persisted under the old "<pool>/<nick>" key shape loads
// through persist.Load + migrateSnapshotKeys + store.Put, and the
// migrated snapshot is then reachable via store.Get("<nick>"). Mirrors
// TestPersist_roundTrip's fixture-write → load → query shape.
func TestPersist_oldFormatKeysMigrateOnLoad(t *testing.T) {
	dir := t.TempDir()
	stateFile := dir + "/state.json"

	reg := migrateTestRegistry(t, "ccw")
	util := 0.55
	state := persist.GatewayState{
		Snapshots: map[string]quota.Snapshot{
			"auto/ccw": {UnifiedStatus: "allowed", Unified5hUtilization: &util},
		},
	}
	data, err := json.Marshal(state)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if err := os.WriteFile(stateFile, data, 0600); err != nil {
		t.Fatalf("write state: %v", err)
	}

	loaded, err := persist.Load(stateFile)
	if err != nil {
		t.Fatalf("persist.Load: %v", err)
	}
	migrated, _ := migrateSnapshotKeys(loaded, reg)
	store := quota.NewStore()
	for key, snap := range migrated {
		store.Put(key, snap)
	}

	got := store.Get("ccw")
	if got.Unified5hUtilization == nil || *got.Unified5hUtilization != util {
		t.Errorf("store.Get(ccw).Unified5hUtilization = %v, want %v (old-format key should be migrated and reachable)", got.Unified5hUtilization, util)
	}
	if store.Get("auto/ccw").Unified5hUtilization != nil {
		t.Errorf("store.Get(auto/ccw) returned a populated snapshot; the migration should have left no old-shape keys in the store")
	}
}

// keysOf returns the keys of m as a sorted slice for stable error messages.
func keysOf(m map[string]quota.Snapshot) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

// runObserver is a test-local mirror of the run() observer closure: it
// extracts the snapshot from resp and Merges it under the resolved backend's
// quota key iff hasQuotaWindow reports true. Mirrors the production change
// in #121 (the hasQuotaWindow gate) and #163 (Merge over Put). The test-file
// mkObserver helper above keeps its HasData() semantics per the issue's
// explicit non-goal.
func runObserver(store *quota.Store) proxy.ResponseObserver {
	return func(resp *http.Response) {
		snap := quota.Extract(resp)
		if !hasQuotaWindow(snap) {
			return
		}
		key := defaultBackendKey
		if resp.Request != nil {
			if b, ok := backend.FromContext(resp.Request.Context()); ok {
				key = b.QuotaKey()
			}
		}
		store.Merge(key, snap)
	}
}

// mkRespWithHeaders builds a minimal *http.Response carrying only the given
// headers — used by the observer tests below to drive the observer closure
// without spinning up a test server.
func mkRespWithHeaders(headers map[string]string) *http.Response {
	h := make(http.Header, len(headers))
	for k, v := range headers {
		h.Set(k, v)
	}
	return &http.Response{
		StatusCode: http.StatusOK,
		Header:     h,
		Request:    &http.Request{},
	}
}

// TestObserver_orgIDOnlyResponseDoesNotErasePriorSnapshot is the core
// #121 regression: a response that carries only anthropic-organization-id
// (e.g. GET /v1/models) must NOT trigger store.Put — the prior snapshot's
// 5h/7d resets must survive, so the UI does not flash the reset cells to
// "-" until the next quota-bearing response.
func TestObserver_orgIDOnlyResponseDoesNotErasePriorSnapshot(t *testing.T) {
	store := quota.NewStore()
	observer := runObserver(store)

	// Seed the store with a snapshot that has live 5h/7d reset fields.
	reset5h := time.Unix(1_700_000_000+3600, 0).UTC()
	reset7d := time.Unix(1_700_000_000+7*24*3600, 0).UTC()
	util := 0.42
	store.Put("b", quota.Snapshot{
		Unified5hReset:       &reset5h,
		Unified7dReset:       &reset7d,
		Unified5hUtilization: &util,
		AsOf:                 time.Unix(1_700_000_000, 0).UTC(),
	})

	// Run the observer against an org-id-only response.
	observer(mkRespWithHeaders(map[string]string{
		"anthropic-organization-id": "org_test123",
	}))

	got := store.Get("b")
	if got.Unified5hReset == nil || !got.Unified5hReset.Equal(reset5h) {
		t.Errorf("after org-id-only response, store.Unified5hReset = %v, want %v (prior snapshot must survive)", got.Unified5hReset, reset5h)
	}
	if got.Unified7dReset == nil || !got.Unified7dReset.Equal(reset7d) {
		t.Errorf("after org-id-only response, store.Unified7dReset = %v, want %v (prior snapshot must survive)", got.Unified7dReset, reset7d)
	}
	if got.Unified5hUtilization == nil || *got.Unified5hUtilization != util {
		t.Errorf("after org-id-only response, store.Unified5hUtilization = %v, want %v", got.Unified5hUtilization, util)
	}
}

// TestObserver_partialResponsePreservesPriorSnapshot is the #167 writer-layer
// regression for #163: a response that carries ONLY the 5h reset must update
// the 5h field while leaving the previously-learned 7d reset intact. This
// pins the Merge (not Put) substitution in the observer path — if runObserver
// reverts to store.Put, the 7d reset blanks and this test fails. The
// Store-level tests in internal/quota only cover Store.Merge in isolation;
// this exercises the live observer closure's use of it.
func TestObserver_partialResponsePreservesPriorSnapshot(t *testing.T) {
	store := quota.NewStore()
	observer := runObserver(store)

	// Seed both windows, as a full earlier response would have. With no
	// backend on the request context the observer files under
	// defaultBackendKey, so seed and read under that same key.
	priorReset5h := time.Unix(1_700_000_000+3600, 0).UTC()
	reset7d := time.Unix(1_700_000_000+7*24*3600, 0).UTC()
	store.Put(defaultBackendKey, quota.Snapshot{
		Unified5hReset: &priorReset5h,
		Unified7dReset: &reset7d,
		AsOf:           time.Unix(1_700_000_000, 0).UTC(),
	})

	// A response carrying only the 5h reset (no 7d header at all).
	newReset5h := time.Unix(1_700_000_000+2*3600, 0).UTC()
	observer(mkRespWithHeaders(map[string]string{
		"anthropic-ratelimit-unified-5h-reset": strconv.FormatInt(newReset5h.Unix(), 10),
	}))

	got := store.Get(defaultBackendKey)
	if got.Unified5hReset == nil || !got.Unified5hReset.Equal(newReset5h) {
		t.Errorf("after partial 5h response, store.Unified5hReset = %v, want %v (present window must update)", got.Unified5hReset, newReset5h)
	}
	if got.Unified7dReset == nil || !got.Unified7dReset.Equal(reset7d) {
		t.Errorf("after partial 5h response, store.Unified7dReset = %v, want %v (absent window's learned reset must survive)", got.Unified7dReset, reset7d)
	}
}

// TestObserver_5hResponseUpdatesSnapshot proves the gate does not over-fire:
// a response that carries the 5h reset must still update the snapshot.
// (Without a backend on the request context, the observer files under
// defaultBackendKey; that's fine — the test only needs to prove the
// observer Put the snapshot at all.)
func TestObserver_5hResponseUpdatesSnapshot(t *testing.T) {
	store := quota.NewStore()
	observer := runObserver(store)

	reset := time.Unix(1_700_000_123, 0).UTC()
	observer(mkRespWithHeaders(map[string]string{
		"anthropic-ratelimit-unified-5h-reset": strconv.FormatInt(reset.Unix(), 10),
	}))

	got := store.Get(defaultBackendKey)
	if got.Unified5hReset == nil || !got.Unified5hReset.Equal(reset) {
		t.Errorf("store.Unified5hReset = %v, want %v (5h reset must be filed)", got.Unified5hReset, reset)
	}
}

// TestObserver_legacyUnifiedStatusOnlyResponseUpdatesSnapshot covers the
// legacy shape: a response with only anthropic-ratelimit-unified-status
// (no 5h/7d split) must still update the snapshot. Anthropic's older
// responses sometimes carry just this header.
func TestObserver_legacyUnifiedStatusOnlyResponseUpdatesSnapshot(t *testing.T) {
	store := quota.NewStore()
	observer := runObserver(store)

	observer(mkRespWithHeaders(map[string]string{
		"anthropic-ratelimit-unified-status": "allowed",
	}))

	got := store.Get(defaultBackendKey)
	if got.UnifiedStatus != "allowed" {
		t.Errorf("store.UnifiedStatus = %q, want %q", got.UnifiedStatus, "allowed")
	}
}

// TestObserver_overageStatusOnlyResponseUpdatesSnapshot covers the overage
// metadata path: a response with only anthropic-ratelimit-unified-overage-status
// must update the snapshot. Overage signals matter for capacity decisions even
// when 5h/7d windows are absent.
func TestObserver_overageStatusOnlyResponseUpdatesSnapshot(t *testing.T) {
	store := quota.NewStore()
	observer := runObserver(store)

	observer(mkRespWithHeaders(map[string]string{
		"anthropic-ratelimit-unified-overage-status": "active",
	}))

	got := store.Get(defaultBackendKey)
	if got.UnifiedOverageStatus != "active" {
		t.Errorf("store.UnifiedOverageStatus = %q, want %q", got.UnifiedOverageStatus, "active")
	}
}

// TestGracefulShutdown_drainsServerBeforeCancellingWriters asserts the
// load-bearing shutdown ordering (issue #201): the HTTP server drains fully
// before the config writer / state persister are cancelled, so a mutation
// acked during the grace window is never orphaned with no writer to persist
// it. The test holds one request in-flight so srv.Shutdown must block, releases
// it just before the drain completes, and fails if cancelWriters runs before
// that release (which is what draining-second would cause).
func TestGracefulShutdown_drainsServerBeforeCancellingWriters(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}

	handlerInFlight := make(chan struct{})
	releaseHandler := make(chan struct{})
	mux := http.NewServeMux()
	mux.HandleFunc("/slow", func(w http.ResponseWriter, r *http.Request) {
		close(handlerInFlight)
		<-releaseHandler
		w.WriteHeader(http.StatusOK)
	})
	srv := &http.Server{Handler: mux}
	go func() { _ = srv.Serve(ln) }()

	// Fire a request and wait until its handler is executing, so srv.Shutdown
	// must block draining it.
	go func() {
		resp, err := http.Get("http://" + ln.Addr().String() + "/slow")
		if err == nil {
			resp.Body.Close()
		}
	}()
	<-handlerInFlight

	// Release the in-flight handler shortly after shutdown begins, letting the
	// drain complete. Correct ordering calls cancelWriters only after this.
	go func() {
		time.Sleep(50 * time.Millisecond)
		close(releaseHandler)
	}()

	cancelCalled := make(chan struct{})
	cancelWriters := func() {
		// The server must have drained before writers are cancelled: the
		// in-flight handler is released only just before the drain completes,
		// so releaseHandler must already be closed here (issue #201 ordering).
		select {
		case <-releaseHandler:
		default:
			t.Error("cancelWriters called before the server drained (issue #201 ordering violated)")
		}
		close(cancelCalled)
	}

	// Model the writer goroutines: they return (wg.Done) once cancelled.
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { <-cancelCalled; wg.Done() }()

	if err := gracefulShutdown(srv, 5*time.Second, cancelWriters, &wg); err != nil {
		t.Fatalf("gracefulShutdown: %v", err)
	}
	select {
	case <-cancelCalled:
	default:
		t.Fatal("gracefulShutdown returned without cancelling writers")
	}
}

func TestClearHandlerStatuslessSnapshotDoesNotRepark(t *testing.T) {
	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "cred-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_B", "cred-b")
	registry, err := backend.Load("https://api.z.ai/api/anthropic")
	if err != nil {
		t.Fatal(err)
	}
	store := quota.NewStore()
	pools := auto.NewPools(registry, store, nil, io.Discard)
	b, ok := registry.ResolveIn("auto", "a")
	if !ok {
		t.Fatal("ResolveIn(auto, a) not found")
	}
	util := 1.0
	reset := time.Now().UTC().Add(time.Hour)
	store.Put("a", quota.Snapshot{Unified5hUtilization: &util, Unified5hReset: &reset, AsOf: time.Now().UTC()})
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(backend.WithBackend(context.Background(), b))
	resp := &http.Response{StatusCode: http.StatusInternalServerError, Header: make(http.Header), Request: req, Body: io.NopCloser(strings.NewReader("failed"))}
	if err := pools.ModifyResponse(resp); err != nil {
		t.Fatal(err)
	}

	srv := httptest.NewServer(clearHandler(pools))
	t.Cleanup(srv.Close)
	clearResp, err := http.Post(srv.URL+"/_gateway/clear?pool=auto&nick=a", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	clearResp.Body.Close()
	if clearResp.StatusCode != http.StatusOK {
		t.Fatalf("clear status=%d, want 200", clearResp.StatusCode)
	}
	_, _, known, exhausted := pools.Route("auto")
	if !known || exhausted {
		t.Fatalf("Route after clear known=%v exhausted=%v; want an eligible member", known, exhausted)
	}
	status, ok := pools.PoolStatus("auto", store, nil)
	aStatus := ""
	for _, member := range status.Members {
		if member.Nick == "a" {
			aStatus = member.Status
		}
	}
	if !ok || aStatus == "exhausted" || aStatus == "" {
		t.Fatalf("pool status after clear = %+v; want a eligible", status)
	}
}
