// Package debounce provides a single shared debounced-flush loop used by both
// the config-file writer (internal/configfile) and the state persister
// (internal/persist). Both coalesce disk writes at a fixed rate and flush once
// more on shutdown; before this package each carried a line-for-line identical
// copy of that loop, so a correctness fix (e.g. the issue #201 shutdown drain,
// PR #204) had to be written twice and the copies could silently diverge
// (issue #210).
//
// The owner supplies only its flush() payload; this type owns the debounce
// timing, the dirty signal, and the shutdown-drain semantics.
package debounce

import "time"

// DefaultDebounce is the maximum write rate when callers are continuously
// marking dirty. A chatty proxy path (many requests/s) produces at most one
// flush per DefaultDebounce interval.
const DefaultDebounce = 200 * time.Millisecond

// A failed flush is retried after retryMin, doubling per consecutive failure
// up to retryMax and resetting on success (issue #423).
const (
	retryMin = time.Second
	retryMax = 60 * time.Second
)

// Flusher coalesces flush requests with a debounce window. Build with New;
// call Run in a goroutine sharing the shutdown context and MarkDirty whenever
// the underlying state changes. When disabled (enabled == false, e.g. an empty
// output path) MarkDirty is a no-op and Run returns immediately, so the owner
// is a complete no-op with nothing written to disk.
type Flusher struct {
	flush    func() error
	dirty    chan struct{}
	debounce time.Duration
	retryMin time.Duration
	retryMax time.Duration
	enabled  bool
}

// New returns a Flusher that invokes flush after the debounce window elapses.
// flush is called only from the Run goroutine (never from MarkDirty), so it
// must be safe for concurrent use with the objects it reads. A non-nil error
// means nothing was persisted and schedules a retry; reporting it is the
// owner's job. When enabled is false the Flusher is inert.
func New(enabled bool, debounce time.Duration, flush func() error) *Flusher {
	return &Flusher{
		flush:    flush,
		dirty:    make(chan struct{}, 1),
		debounce: debounce,
		retryMin: retryMin,
		retryMax: retryMax,
		enabled:  enabled,
	}
}

// MarkDirty signals that the underlying state changed. The call is
// non-blocking: if a flush is already pending it is absorbed into the size-1
// buffered channel. Safe to call while holding any unrelated lock. No-op when
// disabled.
func (f *Flusher) MarkDirty() {
	if !f.enabled {
		return
	}
	select {
	case f.dirty <- struct{}{}:
	default:
	}
}

// Run drives the debounced flush loop until ctx is done, then performs one
// final flush so any change observed up to context cancellation is persisted.
// Callers cancel this context only after the HTTP server has drained, so a
// change acked during the shutdown grace window is still captured (issue #201).
//
// A failed flush stays pending and is retried with backoff. Callers have
// already acked the change and nothing else is guaranteed to mark dirty again,
// so dropping it would lose the change on restart even after the disk recovers
// (issue #423). Shutdown makes one attempt whatever its result: exit must not
// wait on a disk that may never come back. If that attempt fails, the change is
// marked dirty again: an abandoned handoff (issue #431) calls Run a second time
// and must still save it.
func (f *Flusher) Run(ctx interface{ Done() <-chan struct{} }) {
	if !f.enabled {
		return
	}
	var pending bool
	var deadline time.Time
	backoff := f.retryMin

	for {
		var waitCh <-chan time.Time
		if pending {
			waitCh = time.After(time.Until(deadline))
		}

		select {
		case <-ctx.Done():
			// A dirty signal may be buffered but not yet promoted to pending
			// (Go's select is uniform-random, so ctx.Done() can win over a
			// simultaneously-ready dirty). Drain it so the final flush is not
			// skipped, dropping the last mutation before shutdown (issue #201).
			select {
			case <-f.dirty:
				pending = true
			default:
			}
			if pending {
				if err := f.flush(); err != nil { // already logged by the owner
					f.MarkDirty()
				}
			}
			return
		case <-f.dirty:
			// Only ever pull the deadline in: a burst keeps its first
			// deadline, while a new change cuts a long retry wait short.
			if d := time.Now().Add(f.debounce); !pending || d.Before(deadline) {
				deadline = d
			}
			pending = true
		case <-waitCh:
			if err := f.flush(); err != nil {
				deadline = time.Now().Add(backoff)
				backoff = min(backoff*2, f.retryMax)
				continue
			}
			pending = false
			backoff = f.retryMin
		}
	}
}
