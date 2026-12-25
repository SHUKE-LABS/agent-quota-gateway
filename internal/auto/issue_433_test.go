package auto

import (
	"context"
	"errors"
	"maps"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// issue433Pools parks ccz in pools a and b on a weekly 429 four days out: each
// pool holds its own quota park and the shared store holds the rejected window.
func issue433Pools(t *testing.T) (*Pools, *quota.Store, *fixedClock) {
	t.Helper()
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	p := reprobePools(t, clock, store, testDefaultBaseURL)
	reset := clock.now().Add(96 * time.Hour)
	store.Put("ccz", windowSnap("7d", unifiedStatusRejected, 1, reset, clock.now()))
	for _, pool := range []string{"a", "b"} {
		p.byPool[pool].record429("ccz", reset)
	}
	return p, store, clock
}

// issue433Parks copies every recorded park, both kinds, of pools a and b.
func issue433Parks(p *Pools) (exhausted map[string]map[string]time.Time, credential map[string]map[string]credentialParkEntry) {
	exhausted = map[string]map[string]time.Time{}
	credential = map[string]map[string]credentialParkEntry{}
	for name, c := range p.byPool {
		c.mu.Lock()
		exhausted[name], credential[name] = maps.Clone(c.exhausted), maps.Clone(c.credentialPark)
		c.mu.Unlock()
	}
	return exhausted, credential
}

func issue433SameParks(t *testing.T, p *Pools, wantEx map[string]map[string]time.Time, wantCred map[string]map[string]credentialParkEntry) {
	t.Helper()
	gotEx, gotCred := issue433Parks(p)
	for name := range p.byPool {
		if !maps.Equal(gotEx[name], wantEx[name]) || !maps.Equal(gotCred[name], wantCred[name]) {
			t.Errorf("pool %s parks changed:\n got %v %v\nwant %v %v", name, gotEx[name], gotCred[name], wantEx[name], wantCred[name])
		}
	}
}

// TestIssue433_healthyReprobeReleasesSiblingQuotaPark: the sibling's own quota
// park is gone, not just hidden while the snapshot is fresh.
func TestIssue433_healthyReprobeReleasesSiblingQuotaPark(t *testing.T) {
	p, store, clock := issue433Pools(t)
	var calls atomic.Int32
	fresh := windowSnap("7d", "allowed", 0.01, clock.now().Add(7*24*time.Hour), clock.now())
	res, status, err := p.Reprobe(context.Background(), "a", "ccz", staticQuery(&calls, fresh, nil))
	if err != nil || status != http.StatusOK || !res.Healthy {
		t.Fatalf("Reprobe = %+v, %d, %v; want healthy 200", res, status, err)
	}

	clock.t = clock.t.Add(6 * time.Minute) // past storeSnapshotFreshness
	for _, pool := range []string{"a", "b"} {
		ps, _ := p.PoolStatus(pool, store, nil)
		if got := memberStatus_(ps, "ccz"); got == "exhausted" || memberParked_(ps, "ccz") {
			t.Errorf("pool %s: ccz status %q parked %v, want released", pool, got, memberParked_(ps, "ccz"))
		}
	}
	// b's sticky pointer sits on b2 since the 429; ccz must take over from it.
	p.byPool["b"].record429("b2", clock.now().Add(time.Hour))
	if b, _, _, dry := p.Route("b"); dry || b.Nick != "ccz" {
		t.Errorf("Route(b) = %q dry=%v, want ccz", b.Nick, dry)
	}
}

// TestIssue433_siblingReleaseNotifiesPersister: only the sibling is parked, so
// the notification can come from nothing but its release.
func TestIssue433_siblingReleaseNotifiesPersister(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	p := reprobePools(t, clock, quota.NewStore(), testDefaultBaseURL)
	p.byPool["b"].record429("ccz", clock.now().Add(96*time.Hour))
	var mutations, calls atomic.Int32
	p.SetOnMutate(func() { mutations.Add(1) })
	fresh := windowSnap("7d", "allowed", 0.01, clock.now().Add(7*24*time.Hour), clock.now())
	if _, status, err := p.Reprobe(context.Background(), "a", "ccz", staticQuery(&calls, fresh, nil)); err != nil {
		t.Fatalf("Reprobe = %d, %v", status, err)
	}
	if n := mutations.Load(); n != 1 {
		t.Errorf("persister notified %d times, want 1", n)
	}
}

// TestIssue433_unprovenReprobeKeepsEveryPark: a still-rejected answer and a
// failed query change no park in any pool.
func TestIssue433_unprovenReprobeKeepsEveryPark(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		status int
	}{
		{"still rejected", nil, http.StatusOK},
		{"query failed", errors.New("upstream unreachable"), http.StatusBadGateway},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, _, clock := issue433Pools(t)
			ex, cred := issue433Parks(p)
			var calls atomic.Int32
			rejected := windowSnap("7d", unifiedStatusRejected, 1, clock.now().Add(30*time.Hour), clock.now())
			if _, status, _ := p.Reprobe(context.Background(), "a", "ccz", staticQuery(&calls, rejected, tc.err)); status != tc.status {
				t.Fatalf("Reprobe status = %d, want %d", status, tc.status)
			}
			issue433SameParks(t, p, ex, cred)
		})
	}
}

// TestIssue433_later429KeepsPark: a 429 lands in the sibling after the healthy
// answer is merged and before the parks are released.
func TestIssue433_later429KeepsPark(t *testing.T) {
	p, store, clock := issue433Pools(t)
	newReset := clock.now().Add(48 * time.Hour)
	landed := false
	store.SetOnChange(func() {
		if landed {
			return
		}
		landed = true
		store.Merge("ccz", windowSnap("7d", unifiedStatusRejected, 1, newReset, clock.now()))
		p.byPool["b"].record429("ccz", newReset)
	})
	var calls atomic.Int32
	fresh := windowSnap("7d", "allowed", 0.01, clock.now().Add(7*24*time.Hour), clock.now())
	res, _, err := p.Reprobe(context.Background(), "a", "ccz", staticQuery(&calls, fresh, nil))
	if err != nil || !landed {
		t.Fatalf("Reprobe: err=%v landed=%v", err, landed)
	}
	if res.Healthy {
		t.Error("healthy = true, want false: the account was refused again")
	}
	if got := p.byPool["b"].exhausted["ccz"]; !got.Equal(newReset) {
		t.Errorf("pool b park = %v, want the new 429's %v", got, newReset)
	}
}

// TestIssue433_arkSiblingKeepsAuthParkOnly: the auth park stays in both pools
// while the sibling's independent quota record, which the answer disproves,
// goes, even though the origin reports unhealthy.
func TestIssue433_arkSiblingKeepsAuthParkOnly(t *testing.T) {
	p, store, clock := issue406Pools(t, issue406Ark, issue406Ark.healthy)
	issue406Reject(t, p, "a", "ccz")
	p.byPool["b"].record429("ccz", clock.now().Add(96*time.Hour))

	if issue406Releases["operator reprobe"](t, p) {
		t.Error("healthy = true, want false: the auth park remains")
	}
	issue406WantParked(t, p, store, "a", true)
	issue406WantParked(t, p, store, "b", true)
	if reset, ok := p.byPool["b"].exhausted["ccz"]; ok {
		t.Errorf("pool b quota record %v kept, want released", reset)
	}
}

// TestIssue433_disabledSiblingStaysDisabled: the release drops the park, never
// the operator's disable.
func TestIssue433_disabledSiblingStaysDisabled(t *testing.T) {
	p, store, clock := issue433Pools(t)
	if _, err := p.SetMemberDisabled("b", "ccz", true); err != nil {
		t.Fatalf("SetMemberDisabled: %v", err)
	}
	var calls atomic.Int32
	fresh := windowSnap("7d", "allowed", 0.01, clock.now().Add(7*24*time.Hour), clock.now())
	if res, _, err := p.Reprobe(context.Background(), "a", "ccz", staticQuery(&calls, fresh, nil)); err != nil || !res.Healthy {
		t.Fatalf("Reprobe = %+v, %v; want healthy", res, err)
	}
	ps, _ := p.PoolStatus("b", store, nil)
	if got := memberStatus_(ps, "ccz"); got != "disabled" {
		t.Errorf("pool b: ccz status %q, want disabled", got)
	}
}
