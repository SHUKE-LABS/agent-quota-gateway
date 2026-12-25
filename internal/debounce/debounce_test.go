package debounce

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// runInBackground starts f.Run under a fresh cancellable context and returns
// the cancel func plus a channel closed when Run returns.
func runInBackground(f *Flusher) (context.CancelFunc, <-chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		f.Run(ctx)
		close(done)
	}()
	return cancel, done
}

func waitClosed(t *testing.T, done <-chan struct{}) {
	t.Helper()
	select {
	case <-done:
	case <-time.After(2 * time.Second):
		t.Fatal("Run did not return after context cancel")
	}
}

// A disabled Flusher never flushes and Run returns immediately.
func TestFlusher_disabledIsNoOp(t *testing.T) {
	var calls int32
	f := New(false, DefaultDebounce, func() error { atomic.AddInt32(&calls, 1); return nil })

	f.MarkDirty() // must not panic and must not enqueue anything

	done := make(chan struct{})
	go func() { f.Run(context.Background()); close(done) }()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("Run on a disabled Flusher should return immediately")
	}
	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("disabled Flusher flushed %d times, want 0", got)
	}
}

// MarkDirty never blocks even with no Run draining: the size-1 buffered
// channel absorbs a burst, coalescing it to a single pending signal.
func TestFlusher_markDirtyNeverBlocks(t *testing.T) {
	f := New(true, DefaultDebounce, func() error { return nil })
	done := make(chan struct{})
	go func() {
		for i := 0; i < 1000; i++ {
			f.MarkDirty() // no Run is draining f.dirty
		}
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("MarkDirty blocked with no drainer")
	}
	if got := len(f.dirty); got != 1 {
		t.Fatalf("buffered signals = %d, want 1 (coalesced)", got)
	}
}

// Rapid MarkDirty calls within one window coalesce into a single flush; a
// later dirty after the window produces a second.
func TestFlusher_coalesces(t *testing.T) {
	var calls int32
	f := New(true, 30*time.Millisecond, func() error { atomic.AddInt32(&calls, 1); return nil })
	cancel, done := runInBackground(f)
	defer waitClosed(t, done)
	defer cancel()

	for i := 0; i < 5; i++ {
		f.MarkDirty()
	}
	time.Sleep(120 * time.Millisecond)
	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("after a burst within one window: %d flushes, want 1", got)
	}

	f.MarkDirty()
	time.Sleep(120 * time.Millisecond)
	if got := atomic.LoadInt32(&calls); got != 2 {
		t.Fatalf("after a second window: %d flushes, want 2", got)
	}
}

// A dirty buffered when the context is already cancelled is still flushed on
// shutdown — the issue #201 / PR #204 select-race drain. Using an
// already-cancelled context makes the ctx.Done() branch win deterministically,
// so the buffered dirty must be drained and flushed exactly once.
func TestFlusher_drainsBufferedDirtyOnCancel(t *testing.T) {
	var calls int32
	// A long debounce guarantees the waitCh timer never fires, so the only
	// path to a flush is the shutdown drain.
	f := New(true, time.Hour, func() error { atomic.AddInt32(&calls, 1); return nil })

	f.MarkDirty() // buffer one dirty before Run ever observes it

	ctx, cancel := context.WithCancel(context.Background())
	cancel() // Done() already closed when Run starts
	f.Run(ctx)

	if got := atomic.LoadInt32(&calls); got != 1 {
		t.Fatalf("buffered dirty on cancel flushed %d times, want 1", got)
	}
}

// With nothing pending and no buffered dirty, cancel triggers no final flush.
func TestFlusher_noFlushWhenClean(t *testing.T) {
	var calls int32
	f := New(true, time.Hour, func() error { atomic.AddInt32(&calls, 1); return nil })

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.Run(ctx)

	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("clean shutdown flushed %d times, want 0", got)
	}
}

// flush is invoked only from the Run goroutine, never from MarkDirty, so a
// caller may hold an unrelated lock across MarkDirty without deadlocking.
func TestFlusher_markDirtyDoesNotCallFlush(t *testing.T) {
	var mu sync.Mutex
	var calls int32
	f := New(true, time.Hour, func() error {
		mu.Lock() // would deadlock if MarkDirty called flush inline under the lock
		calls++
		mu.Unlock()
		return nil
	})
	cancel, done := runInBackground(f)
	defer waitClosed(t, done)
	defer cancel()

	mu.Lock()
	f.MarkDirty()
	mu.Unlock()

	if got := atomic.LoadInt32(&calls); got != 0 {
		t.Fatalf("MarkDirty invoked flush synchronously (%d calls)", got)
	}
}

var errFlush = errors.New("flush failed")

// A failed flush is retried without another MarkDirty, at doubling intervals
// up to the cap, and stops once it succeeds (issue #423).
func TestFlusher_retriesFailedFlushWithBackoff(t *testing.T) {
	const failures = 10
	const lo, hi = 10 * time.Millisecond, 40 * time.Millisecond
	at := make(chan time.Time, failures+10)
	var calls int32
	f := New(true, time.Millisecond, func() error {
		at <- time.Now()
		if atomic.AddInt32(&calls, 1) <= failures {
			return errFlush
		}
		return nil
	})
	f.retryMin, f.retryMax = lo, hi
	cancel, done := runInBackground(f)
	defer waitClosed(t, done)
	defer cancel()

	f.MarkDirty()
	var times []time.Time
	for len(times) < failures+1 {
		select {
		case ts := <-at:
			times = append(times, ts)
		case <-time.After(10 * time.Second):
			t.Fatalf("got %d flushes, want %d", len(times), failures+1)
		}
	}
	// Timers never fire early, so the lower bounds are exact.
	want := lo
	for i := 1; i < len(times); i++ {
		if gap := times[i].Sub(times[i-1]); gap < want {
			t.Errorf("retry %d came after %v, want at least %v", i, gap, want)
		}
		want = min(want*2, hi)
	}
	// Uncapped doubling would make the last gap 5.12 s, so this bound proves
	// the cap while leaving a loaded CI machine two seconds of slack.
	if gap := times[failures].Sub(times[failures-1]); gap > 2*time.Second {
		t.Errorf("last retry came after %v, want it capped near %v", gap, hi)
	}

	time.Sleep(3 * hi)
	if got := atomic.LoadInt32(&calls); got != failures+1 {
		t.Fatalf("%d flushes after success, want %d", got, failures+1)
	}
}

// Cancelling after a failed flush makes exactly one more attempt, even if that
// one fails too, and returns without waiting out the backoff (issue #423).
func TestFlusher_oneAttemptOnCancelAfterFailure(t *testing.T) {
	attempts := make(chan struct{}, 10)
	f := New(true, time.Millisecond, func() error {
		attempts <- struct{}{}
		return errFlush
	})
	f.retryMin, f.retryMax = time.Hour, time.Hour
	cancel, done := runInBackground(f)
	defer cancel()

	f.MarkDirty()
	select {
	case <-attempts:
	case <-time.After(2 * time.Second):
		t.Fatal("first flush never ran")
	}

	cancel()
	waitClosed(t, done)
	if got := len(attempts); got != 1 {
		t.Fatalf("%d attempts after cancel, want 1", got)
	}
}

// A new change does not wait out a long retry backoff: it is flushed after the
// ordinary debounce (issue #423).
func TestFlusher_newChangeCutsBackoffShort(t *testing.T) {
	attempts := make(chan struct{}, 10)
	f := New(true, time.Millisecond, func() error {
		attempts <- struct{}{}
		return errFlush
	})
	f.retryMin, f.retryMax = time.Hour, time.Hour
	cancel, done := runInBackground(f)
	defer waitClosed(t, done)
	defer cancel()

	for i := 1; i <= 2; i++ {
		f.MarkDirty()
		select {
		case <-attempts:
		case <-time.After(2 * time.Second):
			t.Fatalf("change %d was not flushed", i)
		}
	}
}

// A change whose shutdown flush failed is saved by the next Run, with no new
// MarkDirty: an abandoned handoff restarts the loop (issue #431).
func TestFlusher_failedFinalFlushIsRetriedByNextRun(t *testing.T) {
	var calls int32
	saved := make(chan struct{})
	f := New(true, time.Millisecond, func() error {
		if atomic.AddInt32(&calls, 1) == 1 {
			return errors.New("disk full")
		}
		close(saved)
		return nil
	})
	f.MarkDirty()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	f.Run(ctx) // the one shutdown attempt, which fails

	cancel, done := runInBackground(f)
	defer waitClosed(t, done)
	defer cancel()
	waitClosed(t, saved)
}
