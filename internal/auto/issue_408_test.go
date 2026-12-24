package auto

import (
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// issue408Pool builds a z.ai pool ordered as nicks, with a's credential
// rejected until authFor from now and a stored 5h reset for a at quotaFor from
// now. The last nick is active.
func issue408Pool(t *testing.T, authFor, quotaFor time.Duration, nicks ...string) (*Controller, *Preemptor, *fixedClock) {
	t.Helper()
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := newPriorityControllerWithStore(t, -1, clock, store, strings.Join(nicks, ","), nicks...)
	reset := clock.now().Add(quotaFor)
	store.Put(c.resolve(t, "a").QuotaKey(), quota.Snapshot{Unified5hReset: &reset, AsOf: clock.now()})
	if _, current := c.recordCredentialRejection(c.resolve(t, "a"), clock.now().Add(authFor)); !current {
		t.Fatal("setup: credential rejection not recorded")
	}
	c.setCur(nicks[len(nicks)-1])
	return c, newPreemptor([]*Controller{c}, store, 0, clock.now, io.Discard), clock
}

func issue408WantCurrent(t *testing.T, c *Controller, want string) {
	t.Helper()
	if got := c.Current(); got != want {
		t.Errorf("Current() = %q, want %q", got, want)
	}
}

// TestIssue408_authParkDoesNotHideNextMember: a's 5h reset is due, but its
// credential is still rejected, so the same tick must reach healthy b.
func TestIssue408_authParkDoesNotHideNextMember(t *testing.T) {
	c, p, _ := issue408Pool(t, defaultExhaustionWindow, 0, "a", "b", "c")
	p.tick()
	issue408WantCurrent(t, c, "b")
}

// TestIssue408_rejectionAfterSnapshot: a is quota-parked in tick's snapshot and
// its credential is rejected before tick acts on the due 5h reset. The same tick
// must still reach healthy b. The interleaving is driven through propagatePark,
// which preemptView calls between its snapshot and its return whenever it
// extends some member's park, here the active c's.
func TestIssue408_rejectionAfterSnapshot(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	c := newPriorityController(t, -1, clock, io.Discard, "a,b,c", "a", "b", "c")
	c.store = store
	now := clock.now()
	c.park("a", now.Add(defaultExhaustionWindow))
	store.Put(c.resolve(t, "a").QuotaKey(), quota.Snapshot{Unified5hReset: &now, AsOf: now.Add(-time.Hour)})

	full, weekly := 1.0, now.Add(48*time.Hour)
	c.park("c", now.Add(time.Hour))
	c.credentialPark["c"] = credentialParkEntry{reset: now.Add(time.Hour), windowFact: true}
	store.Put(c.resolve(t, "c").QuotaKey(), quota.Snapshot{Unified7dUtilization: &full, Unified7dReset: &weekly, AsOf: now})
	c.setCur("c")

	rejected := false
	c.propagatePark = func(string, credentialParkEntry) {
		if rejected {
			return // the rejection below propagates too
		}
		rejected = true
		c.recordCredentialRejection(c.resolve(t, "a"), now.Add(defaultExhaustionWindow))
		c.setCur("c") // the rejection moved the pool off the parked c
	}
	newPreemptor([]*Controller{c}, store, 0, clock.now, io.Discard).tick()

	if !rejected {
		t.Fatal("setup: the rejection was never interleaved")
	}
	issue408WantCurrent(t, c, "b")
	if _, ok := c.exhausted["a"]; !ok || !c.credentialPark["a"].authRejected {
		t.Error("a's credential park or its exhausted mark was dropped")
	}
}

// TestIssue408_authParkStaysInBackgroundRecovery: the reset must not drop a
// from the exhausted map, the only one background recovery iterates.
func TestIssue408_authParkStaysInBackgroundRecovery(t *testing.T) {
	c, p, clock := issue408Pool(t, defaultExhaustionWindow, 0, "a", "b")
	probes := 0
	c.SetProbeHTTPClient(&http.Client{Transport: issue406RoundTrip(func(r *http.Request) (*http.Response, error) {
		probes++
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
			Body: io.NopCloser(strings.NewReader(issue406Zai.healthy))}, nil
	})})

	p.tick()
	issue408WantCurrent(t, c, "b")
	exhausted, inExhausted := c.exhausted["a"]
	entry, inCredentialPark := c.credentialPark["a"]
	if !inExhausted || !inCredentialPark || !exhausted.Equal(entry.reset) {
		t.Errorf("after tick exhausted[a] = %v (present %v), credentialPark[a] = %+v (present %v); want both, same reset",
			exhausted, inExhausted, entry, inCredentialPark)
	}

	clock.advance(probeCooldown)
	newRecovery([]*Controller{c}, 0, io.Discard).tick()
	if probes != 1 {
		t.Errorf("recovery sent %d probes, want 1", probes)
	}
	if c.isUnavailableLocked("a") {
		t.Error("a still parked after a healthy probe")
	}
	p.tick()
	issue408WantCurrent(t, c, "a")
}

// TestIssue408_preemptsBackOnceAuthParkEnds covers both ways the park ends
// without a probe. The loop wakes at the park's own reset.
func TestIssue408_preemptsBackOnceAuthParkEnds(t *testing.T) {
	t.Run("expired", func(t *testing.T) {
		c, p, clock := issue408Pool(t, defaultExhaustionWindow, 0, "a", "b")
		clock.advance(defaultExhaustionWindow - time.Minute)
		if wait := p.tick(); wait != time.Minute {
			t.Errorf("tick wait = %v, want 1m (the auth park's reset)", wait)
		}
		issue408WantCurrent(t, c, "b")
		clock.advance(time.Minute)
		p.tick()
		issue408WantCurrent(t, c, "a")
	})
	t.Run("cleared", func(t *testing.T) {
		c, p, _ := issue408Pool(t, defaultExhaustionWindow, 0, "a", "b")
		p.tick()
		issue408WantCurrent(t, c, "b")
		c.ClearExhaustedNick("a")
		p.tick()
		issue408WantCurrent(t, c, "a")
	})
}

// TestIssue408_quotaParkOutlivingAuthPark: a also holds an independent, later
// quota park. The loop wakes at the auth park's own reset, not the later of the
// two, and from then on the precise 5h reset supersedes the quota park again.
func TestIssue408_quotaParkOutlivingAuthPark(t *testing.T) {
	c, p, clock := issue408Pool(t, time.Hour, 30*time.Minute, "a", "b")
	c.park("a", clock.now().Add(defaultExhaustionWindow))

	clock.advance(59 * time.Minute) // past the 5h reset, auth park still live
	if wait := p.tick(); wait != time.Minute {
		t.Errorf("tick wait = %v, want 1m (the auth park's reset)", wait)
	}
	issue408WantCurrent(t, c, "b")

	clock.advance(time.Minute)
	p.tick()
	issue408WantCurrent(t, c, "a")
}
