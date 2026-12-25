package auto

import (
	"fmt"
	"net/http"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// Model-scoped limits (issue #435).
//
// Anthropic can reject one model family on a seat whose 5h and 7d windows are
// fine: the other models keep working on the same token. Such a 429 parks the
// seat for that family only. The park lives in the quota store
// (Snapshot.ModelParks), so pools that share the seat share it, and it never
// touches the sticky pointer, a worker's affinity or the whole-seat parks.
// Only the seat returned for a request of that family changes.

// RouteModel implements backend.ModelPoolRouter: Route or RouteWorker, then
// another seat when the chosen one is out for the request's model family.
func (p *Pools) RouteModel(poolName, worker string, family func() string) (backend.Backend, time.Duration, bool, bool) {
	c, ok := p.controller(poolName)
	if !ok || (worker != "" && !backend.IsValidWorkerNickname(worker)) {
		return backend.Backend{}, 0, false, false
	}
	// Reading the body can take as long as the client's upload, so it happens
	// here, before the resolve and with no lock held.
	fam := ""
	if c.hasNativeAnthropicMember() {
		fam = family()
	}
	var b backend.Backend
	var retryAfter time.Duration
	var exhausted bool
	if worker == "" {
		b, retryAfter, exhausted = c.ResolveAuto()
	} else {
		b, retryAfter, exhausted = c.ResolveWorker(worker)
	}
	if fam != "" && !exhausted {
		b = c.seatForModel(b, fam)
	}
	return b, retryAfter, true, exhausted
}

// hasNativeAnthropicMember reports whether any enabled member can hold a family
// park. Without one, the request body is not worth reading.
func (c *Controller) hasNativeAnthropicMember() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	for i, m := range c.members {
		if !c.disabled[m.Nick] && isNativeAnthropicBackend(c.backendAt(i)) {
			return true
		}
	}
	return false
}

// seatForModel returns chosen unless it is parked for family, and then the
// first available seat in effective order that is not. It changes no state.
//
// When every available seat is parked for the family, it returns the one whose
// park ends first. That seat's real 429 is the honest answer for the client,
// and if the upstream lifted the limit early the request simply succeeds.
func (c *Controller) seatForModel(chosen backend.Backend, family string) backend.Backend {
	c.mu.Lock()
	defer c.mu.Unlock()
	if _, parked := c.modelParkedUntilLocked(chosen.Nick, family); !parked {
		return chosen
	}
	best := ""
	var bestUntil time.Time
	for _, nick := range c.effectiveOrderLocked() {
		if c.isUnavailableLocked(nick) {
			continue
		}
		until, parked := c.modelParkedUntilLocked(nick, family)
		if !parked {
			best = nick
			break
		}
		if best == "" || until.Before(bestUntil) {
			best, bestUntil = nick, until
		}
	}
	if b, ok := c.backendByNickLocked(best); ok {
		return b
	}
	return chosen
}

// modelParkedUntilLocked returns the end of nick's live park for family. Caller
// holds c.mu.
func (c *Controller) modelParkedUntilLocked(nick, family string) (time.Time, bool) {
	if c.store == nil {
		return time.Time{}, false
	}
	b, ok := c.backendByNickLocked(nick)
	if !ok {
		return time.Time{}, false
	}
	until, ok := c.store.Get(b.QuotaKey()).ModelParks[family]
	return until, ok && until.After(c.now())
}

// modelParkedNicksLocked returns the members with at least one live family
// park. Caller holds c.mu.
func (c *Controller) modelParkedNicksLocked() []string {
	if c.store == nil {
		return nil
	}
	var nicks []string
	for i, m := range c.members {
		if len(c.store.Get(c.backendAt(i).QuotaKey()).WithoutElapsed(c.now()).ModelParks) > 0 {
			nicks = append(nicks, m.Nick)
		}
	}
	return nicks
}

// clearModelParksLocked ends every family park of nick and reports whether one
// was live. The park is in the shared store, so this frees the seat in every
// pool that holds it. Caller holds c.mu.
func (c *Controller) clearModelParksLocked(nick string) bool {
	if c.store == nil {
		return false
	}
	b, ok := c.backendByNickLocked(nick)
	if !ok {
		return false
	}
	live := len(c.store.Get(b.QuotaKey()).WithoutElapsed(c.now()).ModelParks) > 0
	c.store.ClearModelParks(b.QuotaKey())
	return live
}

// handleModelScoped429 handles a native Anthropic 429 whose rejection is, at
// least in part, about the requested model family. handled is false when it is
// not, and the caller goes on as for any other 429.
//
// It runs before the caller consults the stored snapshot. An older 5h rejection
// there would otherwise turn a scoped 429 into a whole-seat park that lasts
// until the scoped reset, days away.
//
// The unified headers are not in Anthropic's rate-limit docs. The rules follow
// the two captures linked from issue #435.
func (c *Controller) handleModelScoped429(resp *http.Response, b backend.Backend, snap quota.Snapshot) (handled bool, err error) {
	family := backend.ModelFamilyFromContext(resp.Request.Context())
	if c.store == nil || family == "" || !isNativeAnthropicBackend(b) {
		return false, nil
	}
	now := c.now()
	scopedClaim := quota.IsScopedClaim(snap.UnifiedRepresentativeClaim)
	scopedRejected := false
	for _, w := range snap.UnifiedScoped {
		scopedRejected = scopedRejected || w.Status == unifiedStatusRejected
	}

	if snapRejects(snap, now, true) {
		if !scopedClaim {
			return false, nil
		}
		// Both limits are hit. unified-reset belongs to the scoped claim, so
		// the whole-seat park takes its reset from the whole-seat windows.
		if scopedRejected {
			c.store.ParkModel(b.QuotaKey(), family, scopedReset(snap, now))
		}
		reset, known := wholeSeatReset(snap, now)
		return true, c.parkAndFailoverWithSource(resp, b.Nick, reset, "hit 429", !known, !known)
	}

	if snap.UnifiedStatus != unifiedStatusRejected {
		return false, nil // a throttle that happens to report a scoped window
	}
	switch {
	case scopedClaim && (scopedRejected || len(snap.UnifiedScoped) == 0):
	case snap.UnifiedRepresentativeClaim == "" && scopedRejected:
	default:
		return false, nil
	}

	until := scopedReset(snap, now)
	if len(snap.UnifiedScoped) == 0 {
		// No scoped header names the window, so show it under its claim.
		c.store.Merge(b.QuotaKey(), quota.Snapshot{AsOf: snap.AsOf, UnifiedScoped: map[string]quota.ScopedWindow{
			snap.UnifiedRepresentativeClaim: {Status: unifiedStatusRejected, Reset: &until},
		}})
	}
	c.store.ParkModel(b.QuotaKey(), family, until)

	if next := c.seatForModel(b, family); !c.modelParked(next.Nick, family) {
		// The log leaves the family out: it comes from the request body, and
		// bodies are never logged. /_gateway/pool shows it.
		fmt.Fprintf(c.logOut, "auto[%s]: %s model-scoped 429 — out for that model until %s, retry goes to %s\n",
			c.name(), b.Nick, until.UTC().Format(time.RFC3339), next.Nick)
		rewriteTo503(resp)
		return true, nil
	}
	// No seat can serve this model. Retrying cannot help and another model
	// would still work, so the client gets the real 429 with its headers.
	fmt.Fprintf(c.logOut, "auto[%s]: %s model-scoped 429 — no other seat for that model, forwarding it\n", c.name(), b.Nick)
	return true, nil
}

func (c *Controller) modelParked(nick, family string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, parked := c.modelParkedUntilLocked(nick, family)
	return parked
}

// scopedReset is the end of a family park: the latest reset among the rejected
// scoped windows, else unified-reset, else the default window. A missing,
// malformed or already elapsed reset is not usable.
func scopedReset(snap quota.Snapshot, now time.Time) time.Time {
	var until time.Time
	for _, w := range snap.UnifiedScoped {
		if w.Status == unifiedStatusRejected && w.Reset != nil && w.Reset.After(now) && w.Reset.After(until) {
			until = *w.Reset
		}
	}
	if until.IsZero() && snap.UnifiedReset != nil && snap.UnifiedReset.After(now) {
		until = *snap.UnifiedReset
	}
	if until.IsZero() {
		until = now.Add(defaultExhaustionWindow)
	}
	return until
}

// wholeSeatReset is the later reset among the 5h and 7d windows that reject.
// known is false when neither names a usable one and the default window applies.
func wholeSeatReset(snap quota.Snapshot, now time.Time) (reset time.Time, known bool) {
	for _, w := range [...]struct {
		util   *float64
		status string
		reset  *time.Time
	}{
		{snap.Unified5hUtilization, snap.Unified5hStatus, snap.Unified5hReset},
		{snap.Unified7dUtilization, snap.Unified7dStatus, snap.Unified7dReset},
	} {
		if windowBlocks(w.util, w.status, w.reset, snap.AsOf, now) &&
			w.reset != nil && w.reset.After(now) && w.reset.After(reset) {
			reset, known = *w.reset, true
		}
	}
	if !known {
		reset = now.Add(defaultExhaustionWindow)
	}
	return reset, known
}
