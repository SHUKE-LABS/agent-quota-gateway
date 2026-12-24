package auto

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// Issue #407: disabling the sticky member moves the pointer to its
// replacement at once, so the pool views do not wait for an ordinary request
// that worker-only traffic never sends.

func issue407Pools(t *testing.T, concurrency int, priority string, nicks ...string) (*Pools, *Controller, *fixedClock) {
	t.Helper()
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	reg := workerRegistryWithConcurrency(t, concurrency, nicks...)
	if priority != "" {
		reg = workerPriorityRegistry(t, concurrency, priority, nicks...)
	}
	p := NewPools(reg, nil, clock.now, io.Discard)
	return p, p.byPool["auto"], clock
}

func issue407Disable(t *testing.T, p *Pools, nick string, off bool) {
	t.Helper()
	if status, err := p.SetMemberDisabled("auto", nick, off); status != http.StatusOK || err != nil {
		t.Fatalf("SetMemberDisabled(%s, %v): status=%d err=%v", nick, off, status, err)
	}
}

func eachConcurrency(t *testing.T, run func(t *testing.T, concurrency int)) {
	for _, n := range []int{1, 2} {
		t.Run("concurrency="+strconv.Itoa(n), func(t *testing.T) { run(t, n) })
	}
}

func TestIssue407_disablingStickyMovesPointerAndPersists(t *testing.T) {
	for _, tc := range []struct {
		name string
		park map[string]time.Duration
		want string
	}{
		{"first available in declared order", nil, "b"},
		{"skips a parked member", map[string]time.Duration{"b": time.Hour}, "a"},
		{"others parked, soonest to reset", map[string]time.Duration{"b": 2 * time.Hour, "a": time.Hour}, "a"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			eachConcurrency(t, func(t *testing.T, n int) {
				p, c, clock := issue407Pools(t, n, "c,b,a", "a", "b", "c")
				for nick, d := range tc.park {
					c.park(nick, clock.now().Add(d))
				}
				if got := c.Current(); got != "c" {
					t.Fatalf("initial active = %q, want c", got)
				}
				persists := 0
				p.SetOnMutate(func() { persists++ })

				issue407Disable(t, p, "c", true)

				if got := c.Current(); got != tc.want {
					t.Errorf("active = %q, want %s", got, tc.want)
				}
				if got := p.PersistState()["auto"].Sticky; got != tc.want || persists == 0 {
					t.Errorf("persisted sticky = %q after %d notifications, want %s after at least one", got, persists, tc.want)
				}
			})
		})
	}
}

func TestIssue407_allMembersDisabled(t *testing.T) {
	eachConcurrency(t, func(t *testing.T, n int) {
		p, c, _ := issue407Pools(t, n, "", "a", "b", "c")
		for _, step := range []struct{ disable, active string }{{"a", "b"}, {"b", "c"}, {"c", "c"}} {
			issue407Disable(t, p, step.disable, true)
			if got := c.Current(); got != step.active {
				t.Fatalf("active after disabling %s = %q, want %s", step.disable, got, step.active)
			}
		}
		if b, wait, exhausted := c.ResolveAuto(); b.Nick != "c" || wait != 0 || !exhausted {
			t.Errorf("ResolveAuto = %q, %v, %v; want c, 0s, true", b.Nick, wait, exhausted)
		}

		h := backend.WorkerNamespaceMiddleware(backend.Middleware(p, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {
			t.Error("request forwarded to a disabled member")
		})))
		for _, path := range []string{"/v1/messages", "/_aqg/w/w1/v1/messages"} {
			req := httptest.NewRequest(http.MethodPost, path, nil)
			req.Header.Set("Authorization", "Bearer auto")
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, req)
			if rec.Code != http.StatusServiceUnavailable || rec.Header().Get("Retry-After") != "1" ||
				rec.Body.String() != `{"error":"all backends rate-limited"}` {
				t.Errorf("%s: status=%d Retry-After=%q body=%q", path, rec.Code, rec.Header().Get("Retry-After"), rec.Body)
			}
		}

		// Enabling any member takes the pointer off the disabled one.
		issue407Disable(t, p, "b", false)
		if got := c.Current(); got != "b" {
			t.Errorf("active after enabling b = %q, want b", got)
		}
	})
}

// The sticky member b ranks below the available a throughout, so any stray
// re-pick would move the pointer.
func TestIssue407_otherChangesKeepStickyPointer(t *testing.T) {
	mutations := []struct {
		name string
		do   func(p *Pools) (int, error)
	}{
		{"disable another member", func(p *Pools) (int, error) { return p.SetMemberDisabled("auto", "c", true) }},
		{"change priority", func(p *Pools) (int, error) { return p.SetPriority("auto", []string{"c", "a", "d", "b"}) }},
		{"add a member", func(p *Pools) (int, error) {
			return p.AddMember("auto", "0", "cred-0", testDefaultBaseURL, nil)
		}},
		{"move another member", func(p *Pools) (int, error) { return p.MoveMember("auto", "c", "other", nil, false) }},
		{"remove another member", func(p *Pools) (int, error) { return p.RemoveMember("auto", "c") }},
	}
	for _, m := range mutations {
		for _, exhausted := range []bool{false, true} {
			t.Run(m.name+"/exhausted="+strconv.FormatBool(exhausted), func(t *testing.T) {
				eachConcurrency(t, func(t *testing.T, n int) {
					p, c, clock := issue407Pools(t, n, "", "a", "b", "c", "d")
					if status, err := p.AddPool("other", ""); err != nil {
						t.Fatalf("AddPool: status=%d err=%v", status, err)
					}
					c.setCur("b")
					if exhausted {
						c.park("b", clock.now().Add(time.Hour))
					}
					if status, err := m.do(p); err != nil {
						t.Fatalf("mutation: status=%d err=%v", status, err)
					}
					if got := c.Current(); got != "b" {
						t.Errorf("active = %q, want b", got)
					}
				})
			})
		}
	}
}

func TestIssue407_reenabledMemberReturnsThroughPreempt(t *testing.T) {
	eachConcurrency(t, func(t *testing.T, n int) {
		p, c, clock := issue407Pools(t, n, "", "a", "b")
		issue407Disable(t, p, "a", true)
		issue407Disable(t, p, "a", false)
		if got := c.Current(); got != "b" {
			t.Fatalf("active before the preempt tick = %q, want b", got)
		}
		NewPreemptor(p, quota.NewStore(), 0, clock.now, io.Discard).tick()
		if got := c.Current(); got != "a" {
			t.Errorf("active after the preempt tick = %q, want a", got)
		}
	})
}

// A pool with no persisted entry gets no loadState re-anchor, so construction
// itself must not start on a disabled member when a parked one is enabled.
func TestIssue407_startupSkipsDisabledWhenRestParked(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	spec := testRegistry(t, "a", "b", "c").Spec()
	a := spec.Pools["auto"].Members["a"]
	a.Disabled = true
	spec.Pools["auto"].Members["a"] = a
	reg, err := backend.BuildFromSpec(spec, testDefaultBaseURL)
	if err != nil {
		t.Fatalf("BuildFromSpec: %v", err)
	}
	store := quota.NewStore()
	for nick, d := range map[string]time.Duration{"b": 2 * time.Hour, "c": time.Hour} {
		full, reset := 1.0, clock.now().Add(d)
		store.Put(nick, quota.Snapshot{Unified5hStatus: "rejected", Unified5hUtilization: &full, Unified5hReset: &reset, AsOf: clock.now()})
	}
	if got := NewPools(reg, store, clock.now, io.Discard).byPool["auto"].Current(); got != "c" {
		t.Errorf("active = %q, want c, the soonest enabled member", got)
	}
}
