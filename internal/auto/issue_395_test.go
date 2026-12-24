package auto

import (
	"io"
	"net/http"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// TestPreempt_elapsedCodexFallbackResetKeepsPark: a learned its 5h reset as a
// relative fallback, that reset passed, and a 100% 429 then reports 4h left.
// The preemptor prefers the stored reset over the park, so a store still
// holding the elapsed one read as a recovery and cleared the park a second
// later (issue #395).
func TestPreempt_elapsedCodexFallbackResetKeepsPark(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := codexController(t, clock, io.Discard, store, "a", "b")
	a := c.resolve(t, "a")
	// observe mirrors quotaObserver's write, on the test clock.
	observe := func(b backend.Backend, resp *http.Response) {
		snap := quota.Snapshot{AsOf: clock.now()}
		snap.OverlayCodex(store.Get(b.QuotaKey()), quota.ExtractCodex(resp.Header, clock.now()))
		store.Merge(b.QuotaKey(), snap)
	}

	// Only the headers matter here: the store learns T+1h.
	observe(a, resp429Codex(a, clock, codexWin{percent: "40", resetAfterRaw: "3600"}, codexWin{}, ""))

	clock.advance(2 * time.Hour)
	bound := clock.now().Add(4 * time.Hour)
	resp := resp429Codex(a, clock, codexWin{percent: "100", resetAfterRaw: "14400"}, codexWin{}, quota.CodexReachedTypeUsageLimit)
	observe(a, resp)
	if err := c.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	if got := c.Current(); got != "b" {
		t.Fatalf("setup: Current()=%q after a's 429, want b", got)
	}

	pre := newPreemptor([]*Controller{c}, store, 0, clock.now, io.Discard)
	for _, at := range []time.Time{clock.now().Add(time.Second), bound.Add(-time.Second)} {
		clock.advance(at.Sub(clock.now()))
		pre.tick()
		if got := c.Current(); got != "b" {
			t.Fatalf("Current()=%q %v before the bound, want b", got, bound.Sub(at))
		}
		if reset, parked, _, _, _ := codexParkState(t, c, "a"); !parked || !reset.Equal(bound) {
			t.Fatalf("a's park=(%v, %v) %v before the bound, want it held until %v", reset, parked, bound.Sub(at), bound)
		}
	}

	clock.advance(bound.Sub(clock.now()))
	pre.tick()
	if got := c.Current(); got != "a" {
		t.Fatalf("Current()=%q at the bound, want a after preempt-back", got)
	}
}

// TestStatuslessFailureBound_elapsedCodexReset: the failure classifier reads
// the response over a store the observer has not refreshed, and must judge the
// stored reset on the controller's clock, the one the fallback is resolved on.
func TestStatuslessFailureBound_elapsedCodexReset(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := codexController(t, clock, io.Discard, store, "a", "b")
	a := c.resolve(t, "a")
	elapsed := clock.now().Add(-time.Hour)
	store.Put(a.QuotaKey(), quota.Snapshot{Unified5hReset: &elapsed, AsOf: elapsed})

	resp := resp429Codex(a, clock, codexWin{percent: "100", resetAfterRaw: "14400"}, codexWin{}, "")
	resp.StatusCode = http.StatusInternalServerError
	reset, precise, _, full := c.statuslessFailureBound(resp, a)
	if want := clock.now().Add(4 * time.Hour); !full || !precise || !reset.Equal(want) {
		t.Errorf("bound=(%v, precise=%v, full=%v), want (%v, true, true)", reset, precise, full, want)
	}
}
