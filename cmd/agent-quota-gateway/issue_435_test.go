package main

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/persist"
	"github.com/shukebeta/agent-quota-gateway/internal/proxy"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

const scoped429Body = `{"type":"error","error":{"type":"rate_limit_error","message":"model limit"}}`

// upstreamRequest is what the fake Anthropic host received.
type upstreamRequest struct {
	seat    string
	body    string
	length  int64
	chunked bool
}

// scopedGateway is the production handler chain in front of a fake
// api.anthropic.com. The host name has to be the real one, because that is how
// the router recognises a native seat, so the transport maps it to a local
// server.
type scopedGateway struct {
	url    string
	client *http.Client
	pools  *auto.Pools
	store  *quota.Store

	mu       sync.Mutex
	out      map[string]string // "seat model" -> scoped claim the seat rejects it with
	received []upstreamRequest
}

// captured429 is the header set reported in CLIProxyAPI#7197, with the resets
// moved to the future. The capture has no 5h headers.
func captured429(h http.Header, claim string) {
	reset := strconv.FormatInt(time.Now().Add(546534*time.Second).Unix(), 10)
	for k, v := range map[string]string{
		"Retry-After":                                           "546534",
		"X-Should-Retry":                                        "true",
		"Content-Type":                                          "application/json",
		"anthropic-ratelimit-unified-status":                    "rejected",
		"anthropic-ratelimit-unified-reset":                     reset,
		"anthropic-ratelimit-unified-representative-claim":      claim,
		"anthropic-ratelimit-unified-7d-status":                 "allowed",
		"anthropic-ratelimit-unified-7d-utilization":            "0.62",
		"anthropic-ratelimit-unified-7d-reset":                  reset,
		"anthropic-ratelimit-unified-overage-status":            "rejected",
		"anthropic-ratelimit-unified-overage-disabled-reason":   "out_of_credits",
		"anthropic-ratelimit-unified-fallback-percentage":       "0.5",
		"anthropic-ratelimit-unified-7d_oi-status":              "rejected",
		"anthropic-ratelimit-unified-7d_oi-utilization":         "1.0",
		"anthropic-ratelimit-unified-7d_oi-surpassed-threshold": "1.0",
		"anthropic-ratelimit-unified-7d_oi-reset":               reset,
	} {
		if claim == "seven_day_opus" && strings.Contains(k, "7d_oi") {
			continue // the claim-only form
		}
		h.Set(k, v)
	}
}

func newScopedGateway(t *testing.T, concurrency string) *scopedGateway {
	t.Helper()
	g := &scopedGateway{store: quota.NewStore(), out: map[string]string{}, client: &http.Client{Transport: &http.Transport{}}}
	t.Cleanup(g.client.CloseIdleConnections)

	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		seat := strings.TrimPrefix(r.Header.Get("Authorization"), "Bearer cred-")
		var req struct{ Model string }
		_ = json.Unmarshal(body, &req)
		g.mu.Lock()
		g.received = append(g.received, upstreamRequest{seat, string(body), r.ContentLength, len(r.TransferEncoding) > 0})
		claim := g.out[seat+" "+req.Model]
		g.mu.Unlock()
		if claim != "" {
			captured429(w.Header(), claim)
			w.WriteHeader(http.StatusTooManyRequests)
			_, _ = io.WriteString(w, scoped429Body)
			return
		}
		w.Header().Set("anthropic-ratelimit-unified-status", "allowed")
		_, _ = io.WriteString(w, "ok "+seat)
	}))
	t.Cleanup(upstream.Close)

	saved := http.DefaultTransport
	http.DefaultTransport = &http.Transport{DialContext: func(ctx context.Context, network, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, network, upstream.Listener.Addr().String())
	}}
	t.Cleanup(func() { http.DefaultTransport = saved })

	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "cred-a")
	t.Setenv("AQG_POOL_AUTO_BACKEND_B", "cred-b")
	t.Setenv("AQG_POOL_AUTO_CONCURRENCY", concurrency)
	registry, err := backend.Load("http://api.anthropic.com")
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	g.pools = auto.NewPools(registry, g.store, nil, io.Discard)
	proxyHandler, err := proxy.New(quotaObserver(g.store, g.pools), g.pools.ModifyResponse)
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/_gateway/pool", poolHandler(g.store, g.pools, nil))
	mux.HandleFunc("/_gateway/clear", clearHandler(g.pools))
	mux.Handle("/", backend.Middleware(g.pools, proxyHandler))
	gw := httptest.NewServer(backend.WorkerNamespaceMiddleware(mux))
	t.Cleanup(gw.Close)
	g.url = gw.URL
	return g
}

func (g *scopedGateway) limit(seat, model, claim string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.out[seat+" "+model] = claim
}

// send posts body and returns the client's response and the seat it reached.
func (g *scopedGateway) send(t *testing.T, path string, body io.Reader) (resp *http.Response, respBody, seat string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPost, g.url+path, body)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer auto")
	g.mu.Lock()
	before := len(g.received)
	g.mu.Unlock()
	resp, err = g.client.Do(req)
	if err != nil {
		t.Fatalf("POST %s: %v", path, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatalf("read response: %v", err)
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	if len(g.received) != before+1 {
		t.Fatalf("upstream got %d requests, want 1", len(g.received)-before)
	}
	return resp, string(b), g.received[before].seat
}

func (g *scopedGateway) mustSend(t *testing.T, path, body string, wantStatus int, wantSeat string) (*http.Response, string) {
	t.Helper()
	resp, respBody, seat := g.send(t, path, strings.NewReader(body))
	if resp.StatusCode != wantStatus || seat != wantSeat {
		t.Fatalf("%s: status %d from seat %s, want %d from %s", body, resp.StatusCode, seat, wantStatus, wantSeat)
	}
	return resp, respBody
}

const (
	fableFirst = `{"model":"claude-fable-5-1","messages":[{"role":"user","content":"hi"}]}`
	fableLast  = `{"messages":[{"role":"user","content":"hi"}],"model":"claude-fable-5-1"}`
	otherModel = `{"model":"claude-haiku-5-5","messages":[]}`
)

func TestScopedLimit_failsOverForThatModelOnly(t *testing.T) {
	for _, tc := range []struct{ name, body, claim string }{
		{"model before messages", fableFirst, "seven_day_overage_included"},
		{"model after messages", fableLast, "seven_day_overage_included"},
		{"claim without a scoped window", fableFirst, "seven_day_opus"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newScopedGateway(t, "1")
			g.limit("a", "claude-fable-5-1", tc.claim)
			resp, body := g.mustSend(t, "/v1/messages", tc.body, 503, "a")
			if resp.Header.Get("Retry-After") != "1" || strings.Contains(body, "model limit") {
				t.Errorf("switch response: Retry-After %q body %q", resp.Header.Get("Retry-After"), body)
			}
			g.mustSend(t, "/v1/messages", tc.body, 200, "b")
			g.mustSend(t, "/v1/messages", otherModel, 200, "a")
			g.mustSend(t, "/v1/messages?beta=true", tc.body, 200, "b")
			if got := g.pools.PersistState()["auto"].Sticky; got != "a" {
				t.Errorf("sticky pointer moved to %q", got)
			}
		})
	}
}

func TestScopedLimit_workersKeepTheirSeat(t *testing.T) {
	g := newScopedGateway(t, "2")
	g.limit("a", "claude-fable-5-1", "seven_day_overage_included")
	const w1, w2 = "/_aqg/w/one/v1/messages", "/_aqg/w/two/v1/messages"
	g.mustSend(t, w1, otherModel, 200, "a")
	g.mustSend(t, w2, otherModel, 200, "b")
	g.mustSend(t, w1, fableFirst, 503, "a")
	g.mustSend(t, w1, fableFirst, 200, "b")
	g.mustSend(t, w2, fableFirst, 200, "b")
	g.mustSend(t, w1, otherModel, 200, "a")
	affinity := g.pools.PersistState()["auto"].WorkerAffinity
	if affinity["one"] != "a" || affinity["two"] != "b" {
		t.Errorf("affinity = %v, want one:a two:b", affinity)
	}
}

func TestScopedLimit_everySeatOutForwardsThe429(t *testing.T) {
	g := newScopedGateway(t, "1")
	g.limit("a", "claude-fable-5-1", "seven_day_overage_included")
	g.limit("b", "claude-fable-5-1", "seven_day_overage_included")
	g.mustSend(t, "/v1/messages", fableFirst, 503, "a")
	seat := ""
	for i := 0; i < 2; i++ {
		resp, body, got := g.send(t, "/v1/messages", strings.NewReader(fableFirst))
		seat = got
		if resp.StatusCode != 429 || body != scoped429Body || (i == 0 && got != "b") {
			t.Fatalf("attempt %d: status %d seat %s body %q, want the seat's 429", i, resp.StatusCode, got, body)
		}
		want := http.Header{}
		captured429(want, "seven_day_overage_included")
		for k := range want {
			if resp.Header.Get(k) == "" || (!strings.HasSuffix(k, "-Reset") && resp.Header.Get(k) != want.Get(k)) {
				t.Errorf("attempt %d: header %s = %q, want %q", i, k, resp.Header.Get(k), want.Get(k))
			}
		}
	}
	g.mustSend(t, "/v1/messages", otherModel, 200, "a")

	// The upstream lifts the limit early: the next request finds out by itself.
	g.limit(seat, "claude-fable-5-1", "")
	g.mustSend(t, "/v1/messages", fableFirst, 200, seat)
	if parks := g.store.Get(seat).ModelParks; len(parks) != 0 {
		t.Errorf("park survived a success: %v", parks)
	}
}

// A body whose model cannot be read arrives unchanged, on the seat it would
// have reached before, even while that seat is out for a model family.
func TestScopedLimit_unreadableModelIsRoutedAsBefore(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		chunked    bool
	}{
		{name: "no body"},
		{name: "not JSON", body: "model=claude-fable-5-1\x00\xff"},
		{name: "no model", body: `{"messages":[]}`},
		{name: "model not a string", body: `{"model":["claude-fable-5-1"]}`},
		{name: "nested model only", body: `{"metadata":{"model":"claude-fable-5-1"}}`},
		{name: "chunked, no model", body: `{"messages":[]}`, chunked: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			g := newScopedGateway(t, "2")
			g.limit("a", "claude-fable-5-1", "seven_day_overage_included")
			g.mustSend(t, "/_aqg/w/one/v1/messages", fableFirst, 503, "a")
			for _, path := range []string{"/v1/messages", "/_aqg/w/one/v1/messages"} {
				var body io.Reader = strings.NewReader(tc.body)
				if tc.chunked {
					body = io.MultiReader(body) // hides the length
				}
				resp, _, seat := g.send(t, path, body)
				if resp.StatusCode != 200 || seat != "a" {
					t.Errorf("%s: status %d seat %s, want 200 from a", path, resp.StatusCode, seat)
				}
				got := g.received[len(g.received)-1]
				if got.body != tc.body || got.chunked != tc.chunked || (!tc.chunked && got.length != int64(len(tc.body))) {
					t.Errorf("%s: upstream got %+v, want body %q", path, got, tc.body)
				}
			}
			state := g.pools.PersistState()["auto"]
			if state.Sticky != "a" || state.WorkerAffinity["one"] != "a" {
				t.Errorf("state = %+v", state)
			}
		})
	}

	t.Run("chunked with a model", func(t *testing.T) {
		g := newScopedGateway(t, "1")
		g.limit("a", "claude-fable-5-1", "seven_day_overage_included")
		g.mustSend(t, "/v1/messages", fableFirst, 503, "a")
		big := `{"messages":["` + strings.Repeat("x", 1<<20) + `"],"model":"claude-fable-5-1"}`
		resp, _, seat := g.send(t, "/v1/messages", io.MultiReader(strings.NewReader(big)))
		if got := g.received[len(g.received)-1]; resp.StatusCode != 200 || seat != "b" || got.body != big || !got.chunked {
			t.Errorf("status %d seat %s, %d bytes chunked=%v, want 200 from b and all %d bytes", resp.StatusCode, seat, len(got.body), got.chunked, len(big))
		}
	})
}

func TestScopedLimit_poolViewClearAndRestart(t *testing.T) {
	g := newScopedGateway(t, "1")
	g.limit("a", "claude-fable-5-1", "seven_day_overage_included")
	g.mustSend(t, "/v1/messages", fableFirst, 503, "a")

	resp, err := g.client.Get(g.url + "/_gateway/pool?pool=auto")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var view struct {
		Members []struct {
			Nick, Status string
			Parked       bool
			Snapshot     struct {
				Scoped map[string]struct {
					Status      string
					Utilization float64
					Reset       time.Time
				} `json:"unified_scoped"`
				Parks map[string]time.Time `json:"model_parks"`
			}
		}
	}
	if err := json.NewDecoder(resp.Body).Decode(&view); err != nil {
		t.Fatal(err)
	}
	a := view.Members[0]
	window := a.Snapshot.Scoped["7d_oi"]
	if a.Nick != "a" || a.Status != "serving" || a.Parked {
		t.Errorf("member = %+v, want a serving and not parked", a)
	}
	if window.Status != "rejected" || window.Utilization != 1 || time.Until(window.Reset) < 6*24*time.Hour {
		t.Errorf("unified_scoped.7d_oi = %+v", window)
	}
	if until := a.Snapshot.Parks["fable"]; !until.Equal(window.Reset) {
		t.Errorf("model_parks.fable = %v, want the window's reset %v", until, window.Reset)
	}

	// The park survives a restart through the state file.
	path := filepath.Join(t.TempDir(), "state.json")
	raw, err := json.Marshal(persist.GatewayState{Pools: g.pools.PersistState(), Snapshots: g.store.Snapshot()})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o600); err != nil {
		t.Fatal(err)
	}
	state, err := persist.Load(path)
	if err != nil {
		t.Fatal(err)
	}
	if got := state.Snapshots["a"]; !got.ModelParks["fable"].Equal(window.Reset) || got.UnifiedScoped["7d_oi"].Status != "rejected" {
		t.Errorf("restored snapshot = %+v", got)
	}

	clr, err := g.client.Post(g.url+"/_gateway/clear?pool=auto&nick=a", "", nil)
	if err != nil {
		t.Fatal(err)
	}
	defer clr.Body.Close()
	if b, _ := io.ReadAll(clr.Body); !bytes.Contains(b, []byte(`"cleared":true`)) {
		t.Errorf("clear = %s", b)
	}
	g.limit("a", "claude-fable-5-1", "")
	g.mustSend(t, "/v1/messages", fableFirst, 200, "a")
}
