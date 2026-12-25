package auto

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// scopedFixture is a pool of native Anthropic members on a shared store. The
// clock starts at the wall time because quota.Extract stamps AsOf with it.
type scopedFixture struct {
	p     *Pools
	store *quota.Store
	clock *fixedClock
}

func newScopedFixture(t *testing.T, concurrency int, nicks ...string) *scopedFixture {
	t.Helper()
	return newScopedFixtureFor(t, workerRegistryWithConcurrency(t, concurrency, nicks...))
}

func newScopedFixtureFor(t *testing.T, reg *backend.Registry) *scopedFixture {
	t.Helper()
	f := &scopedFixture{store: quota.NewStore(), clock: &fixedClock{t: time.Now().UTC().Truncate(time.Second)}}
	f.p = NewPools(reg, f.store, f.clock.now, io.Discard)
	return f
}

func (f *scopedFixture) unix(d time.Duration) string {
	return strconv.FormatInt(f.clock.now().Add(d).Unix(), 10)
}

// respond feeds one upstream answer for pool/nick through the observer's merge
// and ModifyResponse, as the proxy does. headers are name/value pairs; every
// name but Retry-After gets the anthropic-ratelimit-unified- prefix.
func (f *scopedFixture) respond(t *testing.T, pool, nick, family string, status int, headers ...string) *http.Response {
	t.Helper()
	b := f.p.byPool[pool].resolve(t, nick)
	ctx := backend.WithBackend(context.Background(), b)
	if family != "" {
		ctx = backend.WithModelFamily(ctx, family)
	}
	resp := &http.Response{
		StatusCode: status,
		Header:     http.Header{},
		Request:    httptest.NewRequest(http.MethodPost, "/v1/messages", nil).WithContext(ctx),
		Body:       io.NopCloser(strings.NewReader("upstream body")),
	}
	for i := 0; i < len(headers); i += 2 {
		name := headers[i]
		if name != "Retry-After" {
			name = "anthropic-ratelimit-unified-" + name
		}
		resp.Header.Set(name, headers[i+1])
	}
	if snap := quota.Extract(resp); snap.HasData() {
		f.p.MarkLocalSnapshot(pool, nick)
		f.store.Merge(b.QuotaKey(), snap)
	}
	if err := f.p.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	return resp
}

func (f *scopedFixture) route(t *testing.T, pool, worker, family string) string {
	t.Helper()
	b, _, ok, exhausted := f.p.RouteModel(pool, worker, func() string { return family })
	if !ok || exhausted {
		t.Fatalf("RouteModel(%s, %q, %s): ok=%v exhausted=%v", pool, worker, family, ok, exhausted)
	}
	return b.Nick
}

func (f *scopedFixture) parks(nick string) map[string]time.Time {
	return f.store.Get(nick).ModelParks
}

// TestModifyResponse_modelScopedClassification covers every row of the
// classification table. Rows that must behave as before are also compared with
// the same response on a request whose model is unknown, which never reaches
// the new code.
func TestModifyResponse_modelScopedClassification(t *testing.T) {
	const fiveH, sevenD, scoped = 2 * time.Hour, 50 * time.Hour, 150 * time.Hour
	for _, tc := range []struct {
		name    string
		headers func(f *scopedFixture) []string
		status  int           // what the client gets
		seat    time.Duration // whole-seat park, 0 for none
		family  time.Duration // family park, 0 for none
		asToday bool
	}{
		{
			name: "whole-seat 5h",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "five_hour", "reset", f.unix(fiveH),
					"5h-status", "rejected", "5h-reset", f.unix(fiveH), "7d-status", "allowed", "7d-reset", f.unix(sevenD)}
			},
			status: 503, seat: fiveH, asToday: true,
		},
		{
			name: "whole-seat 7d",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day", "reset", f.unix(sevenD),
					"5h-status", "allowed", "5h-reset", f.unix(fiveH), "7d-status", "rejected", "7d-reset", f.unix(sevenD)}
			},
			status: 503, seat: sevenD, asToday: true,
		},
		{
			name: "whole-seat 7d next to a rejected scoped window",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day", "reset", f.unix(sevenD),
					"7d-status", "rejected", "7d-reset", f.unix(sevenD), "7d_oi-status", "rejected", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, seat: sevenD, asToday: true,
		},
		{
			name: "whole-seat 5h, scoped claim",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(scoped),
					"5h-status", "rejected", "5h-reset", f.unix(fiveH), "7d-status", "allowed", "7d-reset", f.unix(sevenD),
					"7d_oi-status", "rejected", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, seat: fiveH, family: scoped,
		},
		{
			name: "both whole-seat windows, scoped claim: the later reset wins",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(scoped),
					"5h-status", "rejected", "5h-reset", f.unix(fiveH), "7d-status", "rejected", "7d-reset", f.unix(sevenD),
					"7d_oi-status", "allowed", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, seat: sevenD,
		},
		{
			name: "whole-seat without a reset, scoped claim",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_opus", "reset", f.unix(scoped), "5h-status", "rejected"}
			},
			status: 503, seat: defaultExhaustionWindow,
		},
		{
			name: "scoped window rejected",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(scoped),
					"7d-status", "allowed", "7d-utilization", "0.62", "7d-reset", f.unix(sevenD),
					"7d_oi-status", "rejected", "7d_oi-utilization", "1.0", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, family: scoped,
		},
		{
			name: "two scoped windows: the latest rejected reset wins",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(time.Hour),
					"5h_oi-status", "rejected", "5h_oi-reset", f.unix(fiveH), "7d_oi-status", "rejected", "7d_oi-reset", f.unix(sevenD),
					"7d_zz-status", "allowed", "7d_zz-reset", f.unix(scoped)}
			},
			status: 503, family: sevenD,
		},
		{
			name: "elapsed and malformed scoped resets fall back to unified-reset",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(sevenD),
					"5h_oi-status", "rejected", "5h_oi-reset", f.unix(-time.Hour), "7d_oi-status", "rejected", "7d_oi-reset", "soon"}
			},
			status: 503, family: sevenD,
		},
		{
			name: "no usable reset at all",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(-time.Hour),
					"7d_oi-status", "rejected"}
			},
			status: 503, family: defaultExhaustionWindow,
		},
		{
			name: "scoped claim without a scoped window",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_opus", "reset", f.unix(scoped), "7d-status", "allowed"}
			},
			status: 503, family: scoped,
		},
		{
			name: "no claim, scoped window rejected",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "7d_oi-status", "rejected", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, family: scoped,
		},
		{
			name: "scoped claim whose window is allowed",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day_opus", "Retry-After", "30",
					"7d_oi-status", "allowed", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, asToday: true,
		},
		{
			name: "seven_day claim whose window is allowed",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "rejected", "representative-claim", "seven_day", "Retry-After", "30",
					"7d-status", "allowed", "7d_oi-status", "rejected", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, asToday: true,
		},
		{
			name:    "transient",
			headers: func(f *scopedFixture) []string { return []string{"Retry-After", "12"} },
			status:  503, asToday: true,
		},
		{
			name: "transient that reports a rejected scoped window",
			headers: func(f *scopedFixture) []string {
				return []string{"status", "allowed", "representative-claim", "seven_day_overage_included", "Retry-After", "12",
					"7d_oi-status", "rejected", "7d_oi-reset", f.unix(scoped)}
			},
			status: 503, asToday: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newScopedFixture(t, 1, "a", "b")
			now := f.clock.now()
			resp := f.respond(t, "auto", "a", "fable", 429, tc.headers(f)...)
			body := readBody(t, resp)
			if resp.StatusCode != tc.status {
				t.Errorf("status = %d, want %d", resp.StatusCode, tc.status)
			}

			until, parked := f.p.byPool["auto"].exhausted["a"]
			if parked != (tc.seat > 0) || (parked && !until.Equal(now.Add(tc.seat))) {
				t.Errorf("whole-seat park = %v (%v), want +%v", until.Sub(now), parked, tc.seat)
			}
			want := map[string]time.Time(nil)
			if tc.family > 0 {
				want = map[string]time.Time{"fable": now.Add(tc.family)}
			}
			if got := f.parks("a"); !reflect.DeepEqual(got, want) {
				t.Errorf("family parks = %v, want %v", got, want)
			}
			if tc.family > 0 && tc.seat == 0 {
				if got := f.route(t, "auto", "", "fable"); got != "b" {
					t.Errorf("retry goes to %s, want b", got)
				}
				if got := f.route(t, "auto", "", "haiku"); got != "a" {
					t.Errorf("another model goes to %s, want a", got)
				}
				if got := resp.Header.Get("Retry-After"); got != strconv.Itoa(switchRetryAfterSeconds) {
					t.Errorf("Retry-After = %q, want the switch hint", got)
				}
			}

			if tc.asToday {
				f2 := newScopedFixture(t, 1, "a", "b")
				f2.clock.t = now
				resp2 := f2.respond(t, "auto", "a", "", 429, tc.headers(f2)...)
				if resp.StatusCode != resp2.StatusCode || !reflect.DeepEqual(resp.Header, resp2.Header) || body != readBody(t, resp2) {
					t.Errorf("response differs from the one without a model:\n%d %v\n%d %v", resp.StatusCode, resp.Header, resp2.StatusCode, resp2.Header)
				}
				if a, b := f.p.byPool["auto"].persistState(), f2.p.byPool["auto"].persistState(); !reflect.DeepEqual(a, b) {
					t.Errorf("pool state differs from the one without a model:\n%+v\n%+v", a, b)
				}
			}
		})
	}
}

// An old 5h rejection in the store must not turn a scoped 429 into a
// whole-seat park that lasts until the scoped reset.
func TestModifyResponse_modelScoped429IgnoresOlderRejection(t *testing.T) {
	f := newScopedFixture(t, 1, "a", "b")
	reset, used := f.clock.now().Add(time.Hour), 1.0
	f.store.Put("a", quota.Snapshot{Unified5hStatus: "rejected", Unified5hUtilization: &used, Unified5hReset: &reset, AsOf: f.clock.now()})
	f.respond(t, "auto", "a", "fable", 429, "status", "rejected", "representative-claim", "seven_day_overage_included",
		"reset", f.unix(150*time.Hour), "7d_oi-status", "rejected", "7d_oi-reset", f.unix(150*time.Hour))
	if until, ok := f.p.byPool["auto"].exhausted["a"]; ok {
		t.Errorf("whole seat parked until %v", until)
	}
	if len(f.parks("a")) != 1 {
		t.Errorf("family parks = %v, want one", f.parks("a"))
	}
}

// Members that are not native Anthropic keep today's handling whatever their
// headers say.
func TestModifyResponse_modelScopedHeadersFromOtherVendors(t *testing.T) {
	reg := testRegistry(t, "a", "b")
	spec := reg.Spec()
	pool := spec.Pools["auto"]
	pool.BaseURL = "https://vendor.example"
	spec.Pools["auto"] = pool
	reg, err := backend.BuildFromSpec(spec, testDefaultBaseURL)
	if err != nil {
		t.Fatal(err)
	}
	f := newScopedFixtureFor(t, reg)
	f.respond(t, "auto", "a", "fable", 429, "status", "rejected", "representative-claim", "seven_day_opus", "reset", f.unix(time.Hour))
	if got := f.parks("a"); got != nil {
		t.Errorf("family parks = %v, want none", got)
	}
	if _, _, ok, _ := f.p.RouteModel("auto", "", func() string { t.Error("read the body for a pool without a native seat"); return "" }); !ok {
		t.Error("RouteModel failed")
	}
}

func scopedHeaders(f *scopedFixture, d time.Duration) []string {
	return []string{"status", "rejected", "representative-claim", "seven_day_overage_included", "reset", f.unix(d),
		"7d-status", "allowed", "7d-reset", f.unix(d), "7d_oi-status", "rejected", "7d_oi-utilization", "1.0", "7d_oi-reset", f.unix(d)}
}

func TestRouteModel_everySeatOut(t *testing.T) {
	f := newScopedFixture(t, 1, "a", "b", "c")
	f.respond(t, "auto", "a", "fable", 429, scopedHeaders(f, 30*time.Hour)...)
	f.respond(t, "auto", "b", "fable", 429, scopedHeaders(f, 20*time.Hour)...)
	resp := f.respond(t, "auto", "c", "fable", 429, scopedHeaders(f, 40*time.Hour)...)
	if resp.StatusCode != 429 || resp.Header.Get("anthropic-ratelimit-unified-7d_oi-status") != "rejected" || readBody(t, resp) != "upstream body" {
		t.Errorf("last seat's 429 was not forwarded: %d %v", resp.StatusCode, resp.Header)
	}
	if got := f.route(t, "auto", "", "fable"); got != "b" {
		t.Errorf("with every seat out the request goes to %s, want b, whose park ends first", got)
	}
	if got := f.route(t, "auto", "", "haiku"); got != "a" {
		t.Errorf("another model goes to %s, want a", got)
	}

	// Expiry, without any response in between.
	f.clock.advance(30 * time.Hour)
	if got := f.route(t, "auto", "", "fable"); got != "a" {
		t.Errorf("after a's reset the request goes to %s, want a", got)
	}
	f.clock.advance(-30 * time.Hour)

	// A success ends the park for that family on that seat only.
	f.respond(t, "auto", "a", "haiku", 200, "status", "allowed")
	if len(f.parks("a")) != 1 {
		t.Error("another model's success ended the park")
	}
	f.respond(t, "auto", "a", "fable", 200, "status", "allowed")
	if len(f.parks("a")) != 0 || len(f.parks("b")) != 1 {
		t.Errorf("parks after a's success: a=%v b=%v", f.parks("a"), f.parks("b"))
	}
	if got := f.route(t, "auto", "", "fable"); got != "a" {
		t.Errorf("after a success the request goes to %s, want a", got)
	}
}

// Unavailable seats are never a fallback: a disabled or quota-parked member is
// skipped, and a dry pool still answers with the pool's own 503.
func TestRouteModel_skipsUnavailableSeats(t *testing.T) {
	f := newScopedFixture(t, 1, "a", "b", "c", "d")
	c := f.p.byPool["auto"]
	f.respond(t, "auto", "a", "fable", 429, scopedHeaders(f, 30*time.Hour)...)
	// Past the freshness bound, so a's healthy 7d reading does not retire the
	// whole-seat park written below (issue #145).
	f.clock.advance(2 * storeSnapshotFreshness)
	c.disabled["b"] = true
	c.park("c", f.clock.now().Add(time.Hour))
	if got := f.route(t, "auto", "", "fable"); got != "d" {
		t.Errorf("fallback = %s, want d", got)
	}
	c.park("d", f.clock.now().Add(time.Hour))
	if got := f.route(t, "auto", "", "fable"); got != "a" {
		t.Errorf("only a available: fallback = %s, want a", got)
	}
	c.park("a", f.clock.now().Add(time.Hour))
	if _, wait, ok, exhausted := f.p.RouteModel("auto", "", func() string { return "fable" }); !ok || !exhausted || wait != time.Hour {
		t.Errorf("dry pool: ok=%v exhausted=%v wait=%v, want the 1h pool wait", ok, exhausted, wait)
	}
}

func TestRouteModel_unknownPoolLeavesBodyUnread(t *testing.T) {
	f := newScopedFixture(t, 1, "a")
	if _, _, ok, _ := f.p.RouteModel("nope", "", func() string { t.Error("read the body"); return "" }); ok {
		t.Error("unknown pool resolved")
	}
}

// RouteModel must resolve exactly once and leave the same state behind as
// Route and RouteWorker, whether or not it then picks another seat.
func TestRouteModel_sameStateAsRoute(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		for _, family := range []string{"", "haiku", "fable"} {
			today := newScopedFixture(t, concurrency, "a", "b", "c")
			model := newScopedFixture(t, concurrency, "a", "b", "c")
			model.clock.t = today.clock.now()
			for _, f := range []*scopedFixture{today, model} {
				f.store.ParkModel("a", "fable", f.clock.now().Add(time.Hour))
			}
			for _, worker := range []string{"w1", "w2", "w3", "", "w1", "w2"} {
				var want backend.Backend
				if worker == "" {
					want, _, _, _ = today.p.Route("auto")
				} else {
					want, _, _, _ = today.p.RouteWorker("auto", worker)
				}
				wantNick := want.Nick
				if family == "fable" && wantNick == "a" {
					wantNick = "b"
				}
				if got := model.route(t, "auto", worker, family); got != wantNick {
					t.Errorf("N=%d family %q worker %q: seat %s, want %s", concurrency, family, worker, got, wantNick)
				}
				a, b := today.p.byPool["auto"], model.p.byPool["auto"]
				if !reflect.DeepEqual(a.persistState(), b.persistState()) || !reflect.DeepEqual(a.workerMember, b.workerMember) {
					t.Errorf("N=%d family %q worker %q: state differs\n%+v\n%+v", concurrency, family, worker, a.persistState(), b.persistState())
				}
			}
		}
	}
}

func sharedSeatRegistry(t *testing.T) *backend.Registry {
	t.Helper()
	scrubPoolEnv(t)
	for _, pool := range []string{"ONE", "TWO"} {
		for _, nick := range []string{"A", "B"} {
			t.Setenv(backend.EnvPrefix+pool+"_BACKEND_"+nick, "cred-"+nick)
		}
	}
	reg, err := backend.Load(testDefaultBaseURL)
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func TestModelPark_sharedAcrossPoolsShownAndCleared(t *testing.T) {
	reg := sharedSeatRegistry(t)
	parkIn := func(t *testing.T) *scopedFixture {
		f := newScopedFixtureFor(t, reg)
		f.respond(t, "one", "a", "fable", 429, scopedHeaders(f, 30*time.Hour)...)
		if got := f.route(t, "two", "", "fable"); got != "b" {
			t.Fatalf("sibling pool sends the family to %s, want b", got)
		}
		return f
	}
	member := func(t *testing.T, f *scopedFixture, pool string) MemberStatus {
		t.Helper()
		st, ok := f.p.PoolStatus(pool, f.store, nil)
		if !ok || st.Members[0].Nick != "a" {
			t.Fatalf("pool status: %+v", st)
		}
		return st.Members[0]
	}

	t.Run("status", func(t *testing.T) {
		f := parkIn(t)
		// As for a member just added to pool two at runtime (issue #111).
		delete(f.p.byPool["two"].poolLocalSnapshots, "a")
		one, two := member(t, f, "one"), member(t, f, "two")
		if one.Status != "serving" || one.Parked {
			t.Errorf("status %q parked=%v, want serving and not parked: the seat serves other models", one.Status, one.Parked)
		}
		if one.Snapshot == nil || len(one.Snapshot.ModelParks) != 1 || len(one.Snapshot.UnifiedScoped) != 1 {
			t.Errorf("pool one snapshot = %+v", one.Snapshot)
		}
		// Pool two has not observed the seat: it shows the park, no quota data.
		if two.Snapshot == nil || len(two.Snapshot.ModelParks) != 1 || two.Snapshot.UnifiedScoped != nil || two.Snapshot.Unified7dStatus != "" {
			t.Errorf("pool two snapshot = %+v, want the park alone", two.Snapshot)
		}
		f.clock.advance(30 * time.Hour)
		if s := member(t, f, "one").Snapshot; s == nil || s.ModelParks != nil || s.UnifiedScoped != nil {
			t.Errorf("elapsed entries still shown: %+v", s)
		}
		if s := member(t, f, "two").Snapshot; s != nil {
			t.Errorf("elapsed park still shown in pool two: %+v", s)
		}
	})

	for name, clearParks := range map[string]func(t *testing.T, f *scopedFixture){
		"nick": func(t *testing.T, f *scopedFixture) {
			if cleared, _, _ := f.p.ClearExhaustedNick("one", "b"); cleared {
				t.Error("cleared b, which has no park")
			}
			if cleared, _, _ := f.p.ClearExhaustedNick("one", "a"); !cleared {
				t.Error("clear reported nothing for a")
			}
		},
		"pool": func(t *testing.T, f *scopedFixture) {
			if cleared, _, _ := f.p.ClearExhausted("one"); !reflect.DeepEqual(cleared, []string{"a"}) {
				t.Errorf("cleared = %v, want [a]", cleared)
			}
		},
		"all": func(t *testing.T, f *scopedFixture) {
			want := map[string][]string{"one": {"a"}, "two": {"a"}}
			if cleared := f.p.ClearAllExhausted(); !reflect.DeepEqual(cleared, want) {
				t.Errorf("cleared = %v, want %v", cleared, want)
			}
		},
	} {
		t.Run("clear "+name, func(t *testing.T) {
			f := parkIn(t)
			clearParks(t, f)
			for _, pool := range []string{"one", "two"} {
				if got := f.route(t, pool, "", "fable"); got != "a" {
					t.Errorf("pool %s still avoids the seat: %s", pool, got)
				}
			}
		})
	}

	t.Run("whole-seat and family park together are reported once", func(t *testing.T) {
		f := parkIn(t)
		f.p.byPool["one"].park("a", f.clock.now().Add(time.Hour))
		if cleared, _, _ := f.p.ClearExhausted("one"); !reflect.DeepEqual(cleared, []string{"a"}) {
			t.Errorf("cleared = %v, want [a]", cleared)
		}
	})
}
