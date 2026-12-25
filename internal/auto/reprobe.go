package auto

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/poller"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// ReprobeQuery runs one upstream quota query for b and returns the fresh
// snapshot to merge into the store (issue #350). The class dispatch —
// poller endpoint, Codex hello request, or a minimal Anthropic Messages call —
// lives with the caller, so this package stays free of proxy/codexhello
// imports. A non-nil error means the query proved nothing: the store and every
// park are left untouched.
type ReprobeQuery func(ctx context.Context, b backend.Backend) (quota.Snapshot, error)

// ReprobeResult is the outcome of an operator reprobe for one pool member.
// Snapshot is the store's merged view after the fresh query, which is what
// routing reads next. Healthy reports that it no longer rejects and that no
// credential-rejection park still holds the member out (issue #406).
type ReprobeResult struct {
	Pool     string
	Nick     string
	Healthy  bool
	Snapshot quota.Snapshot
}

// ErrReprobeQuery wraps a failed upstream query so a caller can tell it from
// the request-validation errors Reprobe also returns.
var ErrReprobeQuery = errors.New("reprobe query failed")

// reprobeCall is one in-flight upstream query shared by every concurrent
// reprobe of the same QuotaKey. snap and err are written by the leader before
// done closes and only read after.
type reprobeCall struct {
	done chan struct{}
	snap quota.Snapshot
	err  error
}

// Reprobe is the operator's "Reset & re-probe" (issue #350): it queries
// upstream once for one member, merges the fresh snapshot into the shared
// store, and reconciles the member's recorded parks against it, in this pool
// and in every other pool sharing the nick.
//
// It exists because a status-bearing rejected store window strands a member
// whose upstream has since reset: sticky follows the pool's other members, so
// the stranded one is never re-forwarded and its snapshot never refreshed, and
// the clear-park path (issue #147) cannot move a store-sourced exhaustion.
//
// Concurrent reprobes of the same QuotaKey — from this pool or any other pool
// sharing the nick — coalesce onto one upstream query. probeCooldown is
// deliberately not consulted: the operator asked now. Unlike the automatic
// recovery path the query is never suppressed by an in-flight automatic probe
// either; both hold their own probeInFlight reference, so neither can clear
// the other's signal.
//
// A healthy result drops the nick's c.exhausted and c.credentialPark entries
// here and in every sibling pool. Unlike recoverParked, it reaches a sibling's
// own quota park too (issue #433); see releaseHealthyQuotaElsewhere. For a provider
// whose quota query does not use the member credential (Ark), a 401/403 park
// stays and the result is not healthy (issue #406). A still-rejecting
// result changes no park: the merged store window, carrying the upstream's
// own reset, keeps the member exhausted. Reprobe never records a park and
// never moves the sticky pointer — the member rejoins rotation through the
// ordinary selection path once its snapshot stops rejecting.
//
// The returned status is the HTTP status for the error: 404 unknown pool, 400
// unknown nick, 409 disabled member, 502 for a failed query (wrapping
// ErrReprobeQuery and the query's own error).
func (p *Pools) Reprobe(ctx context.Context, poolName, nick string, query ReprobeQuery) (ReprobeResult, int, error) {
	name := backend.NormalizeName(poolName)
	normalized := backend.NormalizeName(nick)
	c, ok := p.controller(name)
	if !ok {
		return ReprobeResult{}, http.StatusNotFound, fmt.Errorf("pool not found")
	}
	if normalized == "" {
		return ReprobeResult{}, http.StatusBadRequest, fmt.Errorf("nick is empty after normalization")
	}
	c.mu.Lock()
	b, present := c.backendByNickLocked(normalized)
	disabled := c.disabled[normalized]
	c.mu.Unlock()
	if !present {
		return ReprobeResult{}, http.StatusBadRequest, fmt.Errorf("unknown nick: %s", normalized)
	}
	if disabled {
		return ReprobeResult{}, http.StatusConflict, fmt.Errorf("member disabled")
	}

	snap, err := p.reprobeShared(ctx, b, query)
	if err != nil {
		fmt.Fprintf(c.logOut, "auto[%s]: reprobe for %s failed: %v (snapshot and park unchanged)\n", c.name(), normalized, err)
		return ReprobeResult{}, http.StatusBadGateway, fmt.Errorf("%w: %w", ErrReprobeQuery, err)
	}
	healthy, merged := c.reconcileReprobe(normalized, b, snap)
	p.releaseHealthyQuotaElsewhere(c, b, snap)
	return ReprobeResult{Pool: name, Nick: normalized, Healthy: healthy, Snapshot: merged}, http.StatusOK, nil
}

// reprobeShared runs query for b's QuotaKey once across all concurrent
// callers and merges a successful result into the store before releasing the
// waiters, so every caller reconciles against the same merged snapshot. It
// returns the fresh (pre-merge) snapshot.
//
// The leader runs the query on a context detached from its own request's
// cancellation: followers from other requests share the result, so one
// client hanging up must not fail them. The query bounds its own duration.
// A follower whose own request is cancelled stops waiting.
func (p *Pools) reprobeShared(ctx context.Context, b backend.Backend, query ReprobeQuery) (quota.Snapshot, error) {
	key := b.QuotaKey()
	p.reprobeMu.Lock()
	if call, ok := p.reprobeCalls[key]; ok {
		p.reprobeMu.Unlock()
		select {
		case <-call.done:
			return call.snap, call.err
		case <-ctx.Done():
			return quota.Snapshot{}, ctx.Err()
		}
	}
	if p.reprobeCalls == nil {
		p.reprobeCalls = make(map[string]*reprobeCall)
	}
	call := &reprobeCall{done: make(chan struct{})}
	p.reprobeCalls[key] = call
	p.reprobeMu.Unlock()

	// Hold an in-flight reference in every pool that carries the nick, so the
	// automatic recovery probe (issue #124/#242) for the same account skips
	// it everywhere while this query runs.
	holders := p.beginProbeEverywhere(b.Nick, key)
	call.snap, call.err = query(context.WithoutCancel(ctx), b)
	if call.err == nil && p.store != nil {
		p.store.Merge(key, call.snap)
	}
	for _, c := range holders {
		c.mu.Lock()
		c.endProbeLocked(key)
		c.mu.Unlock()
	}

	p.reprobeMu.Lock()
	delete(p.reprobeCalls, key)
	p.reprobeMu.Unlock()
	close(call.done)
	return call.snap, call.err
}

// beginProbeEverywhere takes one probeInFlight reference on key in every
// controller whose pool contains nick, returning those controllers so the
// caller releases exactly the references it took. One controller lock at a
// time — never two at once.
func (p *Pools) beginProbeEverywhere(nick, key string) []*Controller {
	var holders []*Controller
	for _, c := range p.controllersSnapshot() {
		c.mu.Lock()
		if c.indexOf(nick) >= 0 {
			c.beginProbeLocked(key)
			holders = append(holders, c)
		}
		c.mu.Unlock()
	}
	return holders
}

// reconcileReprobe marks this pool as having observed nick's snapshot (issue
// #111) and, when the merged store snapshot no longer rejects, drops nick's
// recorded parks here. A credential-rejection park the query could not disprove
// stays and makes the verdict false; see releaseHealthyQuotaLocked. It reports
// the verdict and the snapshot it was judged on.
func (c *Controller) reconcileReprobe(nick string, b backend.Backend, fresh quota.Snapshot) (bool, quota.Snapshot) {
	c.MarkLocalSnapshot(nick)

	c.mu.Lock()
	defer c.mu.Unlock()
	healthy, merged := c.reprobeVerdictLocked(b, fresh)
	if !healthy {
		fmt.Fprintf(c.logOut, "auto[%s]: reprobe for %s still rejected; member stays exhausted\n", c.name(), nick)
		return false, merged
	}
	healthy, _ = c.releaseHealthyQuotaLocked(nick, !poller.QuotaVerifiesCredential(b.BaseURL))
	if healthy {
		fmt.Fprintf(c.logOut, "auto[%s]: reprobe for %s returned healthy; park (if any) cleared\n", c.name(), nick)
	} else {
		fmt.Fprintf(c.logOut, "auto[%s]: reprobe for %s returned healthy quota; credential-rejection park retained\n", c.name(), nick)
	}
	return healthy, merged
}

// reprobeVerdictLocked judges b on the store's current merged snapshot, or on
// fresh alone without a store, and returns the snapshot it judged. Reading the
// store under c.mu is what protects a 429 received since the answer: the
// response observer merges its rejected window before the park is recorded, so
// a park visible under this lock comes with a snapshot that rejects. A 429
// without quota headers leaves no such trace and is released.
// Caller holds c.mu.
func (c *Controller) reprobeVerdictLocked(b backend.Backend, fresh quota.Snapshot) (bool, quota.Snapshot) {
	merged := fresh
	if c.store != nil {
		merged = c.store.Get(b.QuotaKey())
	}
	return !snapRejects(merged, c.now(), poller.LongWindowBlocksExhaustion(b.BaseURL)), merged
}

// releaseHealthyQuotaElsewhere drops the recorded parks of probed's nick in
// every pool but origin whose own verdict on the merged snapshot is healthy
// (issue #433). Without it a sibling's quota park, recorded by its own 429, is
// only hidden while the shared snapshot is fresh (storeSnapshotFreshness) and
// then holds the member out again until the old reset.
//
// It does not depend on origin's result: origin reports unhealthy when an
// auth-rejection park survives (issue #406), yet a sibling's independent quota
// park is disproved all the same. A still-rejecting snapshot fails each pool's
// verdict, so nothing changes. Whether auth parks are spared follows the
// upstream that was queried, since that is what the evidence is about.
//
// One Controller.mu at a time, with p.mu read-held across the loop, for the
// reasons given on propagateCredentialParkClear.
func (p *Pools) releaseHealthyQuotaElsewhere(origin *Controller, probed backend.Backend, fresh quota.Snapshot) {
	keepAuth := !poller.QuotaVerifiesCredential(probed.BaseURL)
	p.mu.RLock()
	defer p.mu.RUnlock()
	for _, c := range p.byPool {
		if c == origin {
			continue
		}
		c.mu.Lock()
		if b, ok := c.backendByNickLocked(probed.Nick); ok {
			if healthy, _ := c.reprobeVerdictLocked(b, fresh); healthy {
				c.releaseHealthyQuotaLocked(b.Nick, keepAuth)
			}
		}
		c.mu.Unlock()
	}
}
