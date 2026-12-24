package auto

import (
	"net/http"
	"testing"
	"time"
)

// Issue #414: when the sticky member leaves the pool while every remaining
// enabled member is parked, the pointer moves at once to the one that resets
// soonest. Worker-only traffic never moves it, so it stayed empty until a reset.

// issue414Departures are the two ways a member leaves a pool.
var issue414Departures = []struct {
	name string
	do   func(p *Pools, nick string) (int, error)
}{
	{"remove", func(p *Pools, nick string) (int, error) { return p.RemoveMember("auto", nick) }},
	{"move", func(p *Pools, nick string) (int, error) { return p.MoveMember("auto", nick, "other", nil, false) }},
}

// The declared order d,c,b,a differs from both the nick order and the reset
// order, so each case tells the three apart.
func TestIssue414_stickyDepartureMovesPointer(t *testing.T) {
	restParked := map[string]time.Duration{"c": 3 * time.Hour, "b": time.Hour, "a": 2 * time.Hour}
	for _, tc := range []struct {
		name    string
		park    map[string]time.Duration
		disable []string
		want    string
	}{
		{"rest parked, soonest to reset", restParked, nil, "b"},
		{"rest parked, soonest is disabled", restParked, []string{"b"}, "a"},
		{"first available in declared order", map[string]time.Duration{"c": time.Hour}, nil, "b"},
		{"rest disabled", nil, []string{"a", "b", "c"}, ""},
	} {
		for _, d := range issue414Departures {
			t.Run(tc.name+"/"+d.name, func(t *testing.T) {
				eachConcurrency(t, func(t *testing.T, n int) {
					p, c, clock := issue407Pools(t, n, "d,c,b,a", "a", "b", "c", "d")
					if status, err := p.AddPool("other", ""); err != nil {
						t.Fatalf("AddPool: status=%d err=%v", status, err)
					}
					for nick, wait := range tc.park {
						c.park(nick, clock.now().Add(wait))
					}
					for _, nick := range tc.disable {
						issue407Disable(t, p, nick, true)
					}
					if got := c.Current(); got != "d" {
						t.Fatalf("initial active = %q, want d", got)
					}
					persists := 0
					c.onMutate = func() { persists++ }

					if status, err := d.do(p, "d"); status != http.StatusOK || err != nil {
						t.Fatalf("%s d: status=%d err=%v", d.name, status, err)
					}

					if got := c.Current(); got != tc.want {
						t.Errorf("active = %q, want %q", got, tc.want)
					}
					if got := p.PersistState()["auto"].Sticky; got != tc.want {
						t.Errorf("persisted sticky = %q, want %q", got, tc.want)
					}
					if tc.want != "" && persists == 0 {
						t.Error("the persister was not notified")
					}
				})
			})
		}
	}
}

func TestIssue414_emptyPointerStaysUsable(t *testing.T) {
	eachConcurrency(t, func(t *testing.T, n int) {
		p, c, _ := issue407Pools(t, n, "", "a", "b")
		issue407Disable(t, p, "b", true)
		if status, err := p.RemoveMember("auto", "a"); status != http.StatusOK || err != nil {
			t.Fatalf("RemoveMember(a): status=%d err=%v", status, err)
		}
		if _, _, known, exhausted := p.Route("auto"); !known || !exhausted {
			t.Errorf("Route: known=%v exhausted=%v, want true, true", known, exhausted)
		}
		if _, _, known, exhausted := p.RouteWorker("auto", "w1"); !known || !exhausted {
			t.Errorf("RouteWorker: known=%v exhausted=%v, want true, true", known, exhausted)
		}
		issue407Disable(t, p, "b", false)
		if got := c.Current(); got != "b" {
			t.Errorf("active after enabling b = %q, want b", got)
		}

		if status, err := p.RemoveMember("auto", "b"); status != http.StatusOK || err != nil {
			t.Fatalf("RemoveMember(b): status=%d err=%v", status, err)
		}
		if got := c.Current(); got != "" {
			t.Errorf("active of the empty pool = %q, want empty", got)
		}
		if st, ok := p.PoolStatus("auto", nil, nil); !ok || st.Active != "" || len(st.Members) != 0 {
			t.Errorf("PoolStatus = %+v, ok=%v; want an empty pool with no active member", st, ok)
		}
	})
}
