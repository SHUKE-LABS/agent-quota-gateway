package auto

import (
	"io"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

func issue386CodexControllers(t *testing.T, clock *fixedClock, store *quota.Store) (*Controller, *Controller) {
	t.Helper()
	scrubPoolEnv(t)
	env := propagationEnv()
	for _, pool := range []string{"A", "B", "C"} {
		env[backend.EnvPrefix+pool+"_BASE_URL"] = "https://chatgpt.com/backend-api/codex"
	}
	for key, value := range env {
		t.Setenv(key, value)
	}
	reg, err := backend.Load(testDefaultBaseURL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := NewPools(reg, store, clock.now, io.Discard)
	origin := pools.byPool["a"]
	sibling := pools.byPool["b"]
	if origin == nil || sibling == nil {
		t.Fatalf("Codex propagation pools missing: a=%v b=%v", origin != nil, sibling != nil)
	}
	sibling.setCur("b2")
	return origin, sibling
}

func persistedCredentialPark(t *testing.T, c *Controller, nick string) CredentialParkPersist {
	t.Helper()
	entry, ok := c.persistState().CredentialPark[nick]
	if !ok {
		t.Fatalf("persisted credential park for %q missing", nick)
	}
	return entry
}

func TestCodexParkStampsAndPropagatesLongWindowBound(t *testing.T) {
	for _, tc := range []struct {
		name       string
		resetAfter bool
	}{
		{name: "absolute secondary reset", resetAfter: false},
		{name: "relative secondary reset", resetAfter: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
			store := quota.NewStore()
			origin, sibling := issue386CodexControllers(t, clock, store)
			backendA := origin.resolve(t, "ccz")
			weeklyReset := clock.now().Add(80 * time.Hour)
			secondary := codexWin{percent: "100"}
			if tc.resetAfter {
				secondary.resetAfterRaw = "288000"
			} else {
				secondary.resetIn = 80 * time.Hour
			}
			resp := resp429Codex(backendA, clock,
				codexWin{percent: "100", resetIn: 2 * time.Hour},
				secondary, quota.CodexReachedTypeUsageLimit)

			// Mirror quotaObserver's write before ModifyResponse, including
			// its Codex overlay and the response timestamp.
			observed := quota.Extract(resp)
			observed.OverlayCodex(store.Get(backendA.QuotaKey()), quota.ExtractCodex(resp.Header, clock.now()))
			observed.AsOf = clock.now()
			store.Merge(backendA.QuotaKey(), observed)

			if err := origin.ModifyResponse(resp); err != nil {
				t.Fatalf("ModifyResponse: %v", err)
			}
			entry := persistedCredentialPark(t, origin, "ccz")
			if !entry.LongWindowBound {
				t.Fatalf("origin park=%+v, want longWindowBound=true", entry)
			}
			if !entry.Reset.Equal(weeklyReset) {
				t.Fatalf("origin reset=%v, want weekly reset %v", entry.Reset, weeklyReset)
			}

			sibling.mu.Lock()
			siblingEntry, propagated := sibling.credentialPark["ccz"]
			_, locallyExhausted := sibling.exhausted["ccz"]
			sibling.mu.Unlock()
			if !propagated || !siblingEntry.LongWindowBound || !siblingEntry.Reset.Equal(weeklyReset) {
				t.Fatalf("sibling propagated park=%+v,%v, want weekly long-bound park", siblingEntry, propagated)
			}
			if locallyExhausted {
				t.Fatal("sibling acquired local exhaustion; propagation should carry only credentialPark")
			}
		})
	}
}

func TestStatuslessFailureStampsLongWindowBound(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := issue316Controller(t, "https://chatgpt.com/backend-api/codex", clock, store)
	c.setCur("b")
	full := 1.0
	fiveReset := clock.now().Add(2 * time.Hour)
	weeklyReset := clock.now().Add(80 * time.Hour)
	store.Put("a", quota.Snapshot{
		Unified5hUtilization: &full,
		Unified5hReset:       &fiveReset,
		Unified7dUtilization: &full,
		Unified7dReset:       &weeklyReset,
		AsOf:                 clock.now(),
	})

	statuslessFailure(t, c, "a", 500)
	entry := persistedCredentialPark(t, c, "a")
	if !entry.LongWindowBound {
		t.Fatalf("statusless park=%+v, want longWindowBound=true", entry)
	}
	if !entry.Reset.Equal(weeklyReset) {
		t.Fatalf("statusless reset=%v, want weekly reset %v", entry.Reset, weeklyReset)
	}
}

func TestPreempt_legacyWeeklyParkSurvivesStaleSnapshot(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := issue316Controller(t, "https://chatgpt.com/backend-api/codex", clock, store)
	c.setCur("b")
	full := 1.0
	fiveReset := clock.now().Add(-time.Minute)
	weeklyReset := clock.now().Add(6 * time.Hour)
	store.Put("a", quota.Snapshot{
		Unified5hUtilization: &full,
		Unified5hReset:       &fiveReset,
		Unified7dUtilization: &full,
		Unified7dReset:       &weeklyReset,
		AsOf:                 clock.now(),
	})

	saved := PoolPersistState{
		Sticky:    "b",
		Exhausted: map[string]time.Time{"a": weeklyReset},
		CredentialPark: map[string]CredentialParkPersist{
			"a": {Reset: weeklyReset},
		},
	}
	restarted := issue316Controller(t, "https://chatgpt.com/backend-api/codex", clock, store)
	restarted.loadState(saved.Sticky, saved.Exhausted, nil)
	restarted.loadCredentialPark(saved.CredentialPark)

	clock.advance(storeSnapshotFreshness + time.Minute)
	pre := newPreemptor([]*Controller{restarted}, store, 0, clock.now, io.Discard)
	pre.tick()
	if got := restarted.Current(); got != "b" {
		t.Fatalf("Current()=%q after stale 5h reset, want fallback b", got)
	}
	if !memberParked(restarted.poolStatus(store, nil, nil), "a") {
		t.Fatal("legacy weekly park was shortened at the stale 5h reset")
	}

	clock.advance(weeklyReset.Sub(clock.now()))
	pre.tick()
	if got := restarted.Current(); got != "a" {
		t.Fatalf("Current()=%q at weekly reset, want a after preempt-back", got)
	}
}

func TestCodexFiveHourOnlyParkDoesNotSetLongWindowBound(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	c := codexController(t, clock, io.Discard, nil, "a", "b")
	resp := resp429Codex(c.resolve(t, "a"), clock,
		codexWin{percent: "100", resetIn: 2 * time.Hour},
		codexWin{percent: "55", resetIn: 80 * time.Hour},
		quota.CodexReachedTypeUsageLimit)
	if err := c.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	entry := persistedCredentialPark(t, c, "a")
	if entry.LongWindowBound {
		t.Fatalf("5h-only Codex park=%+v, want longWindowBound=false", entry)
	}
}
