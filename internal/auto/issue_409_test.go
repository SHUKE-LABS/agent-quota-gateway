package auto

import (
	"fmt"
	"io"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// issue409Pools builds auto{a,b}, where a is about to be parked, and other{x,y},
// which does not hold a. a sorts first in other, so only a park keeps new
// assignments there off it.
func issue409Pools(t *testing.T) (*Pools, *quota.Store, *fixedClock) {
	t.Helper()
	clock := newMoveClock()
	store := quota.NewStore()
	p := loadPoolsWithStore(t, clock, store, map[string]string{
		backend.EnvPrefix + "AUTO_BACKEND_A":  "cred-a",
		backend.EnvPrefix + "AUTO_BACKEND_B":  "cred-b",
		backend.EnvPrefix + "OTHER_BACKEND_X": "cred-x",
		backend.EnvPrefix + "OTHER_BACKEND_Y": "cred-y",
	})
	p.SetCredentialProbe(rejectingCredentialProbeForTest)
	return p, store, clock
}

// issue409Parks records the two store-unrepresentable park kinds on auto/a
// through the real response path.
var issue409Parks = map[string]func(*testing.T, *Pools, *fixedClock){
	"401": func(t *testing.T, p *Pools, _ *fixedClock) {
		issue406Reject(t, p, "auto", "a")
	},
	"headerless 429": func(t *testing.T, p *Pools, clock *fixedClock) {
		b, _ := p.CurrentRegistry().ResolveIn("auto", "a")
		if err := p.ModifyResponse(resp429(b, clock, 0)); err != nil {
			t.Fatalf("ModifyResponse: %v", err)
		}
	},
}

// issue409Entries are the ways a nick enters a pool that did not hold it. Each
// returns the pool it entered.
var issue409Entries = map[string]func(*Pools) (string, int, error){
	"add": func(p *Pools) (string, int, error) {
		code, err := p.AddMember("other", "a", "", "", nil)
		return "other", code, err
	},
	"upsert": func(p *Pools) (string, int, error) {
		code, err := p.UpsertMember("other", "a", "cred-a", "", nil)
		return "other", code, err
	},
	"move": func(p *Pools) (string, int, error) {
		code, err := p.MoveMember("auto", "a", "other", nil, false)
		return "other", code, err
	},
	"create": func(p *Pools) (string, int, error) {
		code, err := p.CreatePoolWithMember("fresh", "", "a", "", "", nil)
		return "fresh", code, err
	},
}

func issue409Enter(t *testing.T, p *Pools, how string) string {
	t.Helper()
	pool, code, err := issue409Entries[how](p)
	if err != nil || code/100 != 2 {
		t.Fatalf("%s: status=%d err=%v", how, code, err)
	}
	return pool
}

func issue409Member(t *testing.T, p *Pools, store *quota.Store, pool, nick string) MemberStatus {
	t.Helper()
	ps, _ := p.PoolStatus(pool, store, nil)
	for _, m := range ps.Members {
		if m.Nick == nick {
			return m
		}
	}
	t.Fatalf("no %s/%s in status", pool, nick)
	return MemberStatus{}
}

// issue409State reads nick's credential park and exhausted record in pool. The
// returned times are zero when absent.
func issue409State(p *Pools, pool, nick string) (credentialParkEntry, time.Time) {
	c := p.byPool[pool]
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.credentialPark[nick], c.exhausted[nick]
}

func eachIssue409(t *testing.T, run func(t *testing.T, park, how string)) {
	for park := range issue409Parks {
		for how := range issue409Entries {
			t.Run(park+"/"+how, func(t *testing.T) { run(t, park, how) })
		}
	}
}

// TestIssue409_parkFollowsNick: every way into a pool brings the park along
// unchanged, and it survives a restart.
func TestIssue409_parkFollowsNick(t *testing.T) {
	eachIssue409(t, func(t *testing.T, park, how string) {
		p, store, clock := issue409Pools(t)
		issue409Parks[park](t, p, clock)
		before := issue409Member(t, p, store, "auto", "a")
		want, _ := issue409State(p, "auto", "a")
		if !before.Parked || want.windowFact != (park == "headerless 429") || want.authRejected != (park == "401") {
			t.Fatalf("setup: auto/a parked=%v entry=%+v", before.Parked, want)
		}
		mutated := false
		p.SetOnMutate(func() { mutated = true })

		pool := issue409Enter(t, p, how)
		if !mutated {
			t.Error("the state file was not marked dirty")
		}
		if got, _ := issue409State(p, pool, "a"); got != want {
			t.Errorf("inherited entry = %+v, want %+v", got, want)
		}

		reg, err := backend.BuildFromSpec(p.CurrentRegistry().Spec(), testDefaultBaseURL)
		if err != nil {
			t.Fatalf("BuildFromSpec: %v", err)
		}
		restarted := NewPools(reg, store, clock.now, io.Discard)
		restarted.LoadPersistState(p.PersistState())
		for name, pools := range map[string]*Pools{"live": p, "restarted": restarted} {
			got := issue409Member(t, pools, store, pool, "a")
			if !got.Parked || got.ExhaustedUntil == nil || !got.ExhaustedUntil.Equal(*before.ExhaustedUntil) {
				t.Errorf("%s: parked=%v exhausted_until=%v, want true and %v", name, got.Parked, got.ExhaustedUntil, before.ExhaustedUntil)
			}
		}
	})
}

// TestIssue409_requestsAvoidInheritedPark: ordinary requests fail over past a,
// and workers are not assigned to it, at both concurrency modes.
func TestIssue409_requestsAvoidInheritedPark(t *testing.T) {
	eachIssue409(t, func(t *testing.T, park, how string) {
		if how == "create" {
			t.Skip("single-member pool: see TestIssue409_onlyMemberParked")
		}
		p, _, clock := issue409Pools(t)
		issue409Parks[park](t, p, clock)
		pool := issue409Enter(t, p, how)

		p.byPool[pool].park("x", clock.now().Add(time.Hour))
		if b, _, _, dry := p.Route(pool); dry || b.Nick != "y" {
			t.Errorf("ordinary request routed to %q (dry %v), want y", b.Nick, dry)
		}
		for _, concurrency := range []int{1, 2} {
			if code, err := p.SetConcurrency(pool, concurrency); err != nil {
				t.Fatalf("SetConcurrency(%d): status=%d err=%v", concurrency, code, err)
			}
			for _, worker := range []string{"w1", "w2"} {
				if b, _, _, dry := p.RouteWorker(pool, worker); dry || b.Nick != "y" {
					t.Errorf("concurrency %d: %s routed to %q (dry %v), want y", concurrency, worker, b.Nick, dry)
				}
			}
		}
	})
}

// TestIssue409_onlyMemberParked: a pool whose only member arrives parked still
// names it active and answers like any other dry pool: an auth-only park
// forwards the request, a quota park does not.
func TestIssue409_onlyMemberParked(t *testing.T) {
	for park, wantDry := range map[string]bool{"401": false, "headerless 429": true} {
		for _, how := range []string{"create", "add to empty"} {
			t.Run(park+"/"+how, func(t *testing.T) {
				p, _, clock := issue409Pools(t)
				issue409Parks[park](t, p, clock)
				if how == "create" {
					issue409Enter(t, p, how)
				} else {
					if _, err := p.AddPool("fresh", ""); err != nil {
						t.Fatalf("AddPool: %v", err)
					}
					if _, err := p.AddMember("fresh", "a", "", "", nil); err != nil {
						t.Fatalf("AddMember: %v", err)
					}
				}
				if got := p.byPool["fresh"].Current(); got != "a" {
					t.Errorf("active = %q, want a", got)
				}
				if b, _, _, dry := p.Route("fresh"); b.Nick != "a" || dry != wantDry {
					t.Errorf("Route = %q dry=%v, want a dry=%v", b.Nick, dry, wantDry)
				}
			})
		}
	}
}

// TestIssue409_storeReconciliationUnchanged: a fresh healthy snapshot retires
// an inherited quota park, never an inherited auth park.
func TestIssue409_storeReconciliationUnchanged(t *testing.T) {
	eachIssue409(t, func(t *testing.T, park, how string) {
		p, store, clock := issue409Pools(t)
		issue409Parks[park](t, p, clock)
		pool := issue409Enter(t, p, how)
		clock.advance(time.Minute)
		util, reset := 0.1, clock.now().Add(time.Hour)
		store.Put("a", quota.Snapshot{Unified5hUtilization: &util, Unified5hStatus: "allowed", Unified5hReset: &reset, AsOf: clock.now()})
		if got, want := issue409Member(t, p, store, pool, "a").Parked, park == "401"; got != want {
			t.Errorf("parked after a healthy snapshot = %v, want %v", got, want)
		}
	})
}

// TestIssue409_clearReleasesBoth: a clear on either pool releases the other.
func TestIssue409_clearReleasesBoth(t *testing.T) {
	eachIssue409(t, func(t *testing.T, park, how string) {
		if how == "move" {
			t.Skip("the source no longer holds the nick")
		}
		for _, clearTarget := range []bool{false, true} {
			p, store, clock := issue409Pools(t)
			issue409Parks[park](t, p, clock)
			pool := issue409Enter(t, p, how)
			on := "auto"
			if clearTarget {
				on = pool
			}
			if _, _, ok := p.ClearExhausted(on); !ok {
				t.Fatalf("ClearExhausted(%s): unknown pool", on)
			}
			for _, name := range []string{"auto", pool} {
				if issue409Member(t, p, store, name, "a").Parked {
					t.Errorf("clear on %s left %s/a parked", on, name)
				}
			}
		}
	})
}

// TestIssue409_nothingLiveToInherit: neither a healthy member nor one whose
// park has expired, but is not swept yet, brings a park.
func TestIssue409_nothingLiveToInherit(t *testing.T) {
	for how := range issue409Entries {
		for _, expired := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/expired=%v", how, expired), func(t *testing.T) {
				p, store, clock := issue409Pools(t)
				if expired {
					issue409Parks["401"](t, p, clock)
					clock.advance(defaultExhaustionWindow)
				}
				pool := issue409Enter(t, p, how)
				// Read the raw state first: a status read sweeps expired entries.
				if entry, exhausted := issue409State(p, pool, "a"); entry != (credentialParkEntry{}) || !exhausted.IsZero() {
					t.Errorf("target recorded park %+v, exhausted %v; want none", entry, exhausted)
				}
				if issue409Member(t, p, store, pool, "a").Parked {
					t.Error("target reports a parked")
				}
			})
		}
	}
}

// issue409Diverged holds ccz in a, b and c with an auth park in a and a later
// quota park in b, plus an empty pool d.
func issue409Diverged(t *testing.T) (p *Pools, auth, later credentialParkEntry) {
	t.Helper()
	clock := newMoveClock()
	p = loadMovePools(t, clock, propagationEnv())
	if _, err := p.AddPool("d", ""); err != nil {
		t.Fatalf("AddPool: %v", err)
	}
	auth = credentialParkEntry{reset: clock.now().Add(time.Hour), authRejected: true}
	later = credentialParkEntry{reset: clock.now().Add(2 * time.Hour), windowFact: true}
	p.byPool["a"].credentialPark["ccz"] = auth
	p.byPool["a"].exhausted["ccz"] = auth.reset
	p.byPool["b"].credentialPark["ccz"] = later
	return p, auth, later
}

// TestIssue409_latestParkWins: with diverging holders the latest reset is
// inherited with its own flags. A source record for another reset stays behind.
func TestIssue409_latestParkWins(t *testing.T) {
	for _, move := range []bool{false, true} {
		t.Run(fmt.Sprintf("move=%v", move), func(t *testing.T) {
			p, _, later := issue409Diverged(t)
			var err error
			if move {
				_, err = p.MoveMember("a", "ccz", "d", nil, false)
			} else {
				_, err = p.AddMember("d", "ccz", "", "", nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			if got, exhausted := issue409State(p, "d", "ccz"); got != later || !exhausted.IsZero() {
				t.Errorf("d/ccz = %+v, exhausted %v; want %+v and no exhausted record", got, exhausted, later)
			}
		})
	}
}

// TestIssue409_moveOntoHeldNick: the target already has the propagated park, so
// only the source's exhausted mirror is new to it. A later quota reset the
// target observed itself wins, and outlives the auth park.
func TestIssue409_moveOntoHeldNick(t *testing.T) {
	for name, tc := range map[string]struct {
		own        time.Duration // target's independent reset, relative to the auth park's
		wantMirror bool
	}{
		"no own record":      {own: 0, wantMirror: true},
		"earlier own record": {own: -time.Hour, wantMirror: true},
		"later own record":   {own: time.Hour, wantMirror: false},
	} {
		t.Run(name, func(t *testing.T) {
			clock := newMoveClock()
			p := loadMovePools(t, clock, propagationEnv())
			issue406Reject(t, p, "a", "ccz")
			auth, _ := issue409State(p, "a", "ccz")
			own := auth.reset.Add(tc.own)
			if tc.own != 0 {
				p.byPool["b"].park("ccz", own)
			}
			if _, err := p.MoveMember("a", "ccz", "b", nil, false); err != nil {
				t.Fatalf("MoveMember: %v", err)
			}
			want := own
			if tc.wantMirror {
				want = auth.reset
			}
			if got, exhausted := issue409State(p, "b", "ccz"); got != auth || !exhausted.Equal(want) {
				t.Errorf("b/ccz = %+v, exhausted %v; want %+v, exhausted %v", got, exhausted, auth, want)
			}

			p.byPool["b"].clearAuthRejectedPark("ccz")
			_, exhausted := issue409State(p, "b", "ccz")
			if tc.wantMirror && !exhausted.IsZero() {
				t.Errorf("mirror %v outlived its auth park", exhausted)
			}
			if !tc.wantMirror && !exhausted.Equal(own) {
				t.Errorf("own quota record = %v after the auth clear, want %v", exhausted, own)
			}
		})
	}
}

// TestIssue409_movedParkStaysInBackgroundRecovery: recovery iterates the
// exhausted map only, so a moved park without its mirror would never be probed.
func TestIssue409_movedParkStaysInBackgroundRecovery(t *testing.T) {
	p, store, _ := issue406Pools(t, issue406Zai, issue406Zai.healthy)
	if _, err := p.CreatePoolWithMember("d", "", "d2", "cred-d2", issue406Zai.baseURL, nil); err != nil {
		t.Fatalf("CreatePoolWithMember: %v", err)
	}
	p.byPool["d"].SetProbeHTTPClient(p.byPool["a"].probeHTTPClient)
	issue406Reject(t, p, "a", "ccz")
	if _, err := p.MoveMember("a", "ccz", "d", nil, false); err != nil {
		t.Fatalf("MoveMember: %v", err)
	}
	issue406WantParked(t, p, store, "d", true)
	if got := p.byPool["d"].tryRecoverParkedNonActive(); got != "ccz" {
		t.Errorf("background recovery = %q, want ccz", got)
	}
	issue406WantParked(t, p, store, "d", false)
}

// TestIssue409_clearExcludesMembershipChange: a clear must keep membership
// changes out until every sibling is released, or a pool gaining the nick
// midway inherits a park from a sibling still waiting its turn.
func TestIssue409_clearExcludesMembershipChange(t *testing.T) {
	for name, release := range map[string]func(*Controller){
		"operator clear": func(c *Controller) { c.ClearExhaustedNick("ccz") },
		"auth clear":     func(c *Controller) { c.clearAuthRejectedPark("ccz") },
	} {
		t.Run(name, func(t *testing.T) {
			p := loadMovePools(t, newMoveClock(), propagationEnv())
			issue406Reject(t, p, "a", "ccz")
			released, unlocked := 0, 0
			for _, sibling := range []string{"b", "c"} {
				p.byPool[sibling].onMutate = func() {
					released++
					if p.mu.TryLock() {
						p.mu.Unlock()
						unlocked++
					}
				}
			}
			release(p.byPool["a"])
			if released < 2 || unlocked != 0 {
				t.Errorf("%d of %d sibling releases ran with Pools.mu free, want 0 of at least 2", unlocked, released)
			}
		})
	}
}

// TestIssue409_concurrentClearAndCreate: whichever goes first, the new pool
// must not keep a park the clear released.
func TestIssue409_concurrentClearAndCreate(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, propagationEnv())
	for i := range 200 {
		issue406Reject(t, p, "a", "ccz")
		pool := fmt.Sprintf("n%d", i)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			p.ClearExhaustedNick("a", "ccz")
		}()
		go func() {
			defer wg.Done()
			if code, err := p.CreatePoolWithMember(pool, "", "ccz", "", "", nil); code != http.StatusCreated {
				t.Errorf("create %s: status=%d err=%v", pool, code, err)
			}
		}()
		wg.Wait()
		if entry, _ := issue409State(p, pool, "ccz"); entry != (credentialParkEntry{}) {
			t.Fatalf("round %d: new pool kept %+v after the clear", i, entry)
		}
		if _, err := p.RemoveMember(pool, "ccz"); err != nil {
			t.Fatalf("RemoveMember: %v", err)
		}
	}
}
