package auto

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/poller"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// Issue #393: the poller reads every member a pool is using, so a worker on a
// quota-walled non-sticky z.ai member is parked and failed over.

const issue393Interval = 2 * time.Minute

// issue393Quota fakes the z.ai quota endpoint per member: it answers with the
// member's 5h percentage (0 when unset), or a 500 when the member is failing,
// and records which members were asked.
type issue393Quota struct {
	reset   time.Time
	percent map[string]int
	failing map[string]bool
	polled  []string
}

func (q *issue393Quota) RoundTrip(r *http.Request) (*http.Response, error) {
	nick := strings.TrimPrefix(r.Header.Get("Authorization"), "cred-")
	q.polled = append(q.polled, nick)
	resp := &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r}
	body := `{"data":{"limits":[{"type":"TOKENS_LIMIT","percentage":` + strconv.Itoa(q.percent[nick]) +
		`,"nextResetTime":` + strconv.FormatInt(q.reset.UnixMilli(), 10) + `}]}}`
	if q.failing[nick] {
		resp.StatusCode, body = http.StatusInternalServerError, "down"
	}
	resp.Body = io.NopCloser(strings.NewReader(body))
	return resp, nil
}

type issue393Fixture struct {
	clock *fixedClock
	pools *Pools
	c     *Controller
	store *quota.Store
	quota *issue393Quota
	pl    *poller.Poller
	log   *bytes.Buffer
}

// newIssue393Fixture builds z.ai pool "auto" with members a, b, c, wired to a
// real poller the way main does. extra overrides pool env.
func newIssue393Fixture(t *testing.T, concurrency int, extra map[string]string) *issue393Fixture {
	t.Helper()
	env := map[string]string{backend.EnvPrefix + "AUTO_CONCURRENCY": strconv.Itoa(concurrency)}
	for k, v := range extra {
		env[k] = v
	}
	f := &issue393Fixture{clock: &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}, log: &bytes.Buffer{}}
	f.pools, f.store = issue249Pools(t, f.clock, io.Discard, env, "a", "b", "c")
	f.c = f.pools.byPool["auto"]
	f.quota = &issue393Quota{reset: f.clock.now().Add(3 * time.Hour), percent: map[string]int{}, failing: map[string]bool{}}
	f.pl = poller.NewDynamic(f.pools.PoolNames, f.pools.PolledMembers, f.pools.MarkLocalSnapshot, f.store,
		&http.Client{Transport: f.quota}, issue393Interval, f.clock.now, f.log)
	f.pools.SetPoller(f.pl)
	return f
}

// poll runs one cycle and returns the members it asked, in order.
func (f *issue393Fixture) poll() []string {
	f.quota.polled = nil
	f.pl.PollAllForTest(context.Background())
	return f.quota.polled
}

func (f *issue393Fixture) route(t *testing.T, worker, want string) {
	t.Helper()
	b, _, ok, exhausted := f.pools.RouteWorker("auto", worker)
	if !ok || exhausted || b.Nick != want {
		t.Fatalf("RouteWorker(%s) = %q ok=%v exhausted=%v; want %s", worker, b.Nick, ok, exhausted, want)
	}
}

func (f *issue393Fixture) disable(t *testing.T, nick string) {
	t.Helper()
	if _, err := f.pools.SetMemberDisabled("auto", nick, true); err != nil {
		t.Fatalf("SetMemberDisabled(%s): %v", nick, err)
	}
}

func TestIssue393_workerFailsOverOffQuotaWalledMember(t *testing.T) {
	for _, tc := range []struct {
		name     string
		percent  int
		wantNick string
	}{
		{"at cap parks until the polled reset", 100, "c"},
		{"below cap stays a throttle", 50, "b"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue393Fixture(t, 2, nil)
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			f.quota.percent["b"] = tc.percent
			f.poll()

			resp := statuslessFailure(t, f.c, "b", http.StatusTooManyRequests)
			if resp.StatusCode != http.StatusServiceUnavailable {
				t.Fatalf("status = %d; want 503", resp.StatusCode)
			}
			until, parked := f.c.exhaustedUntil("b")
			if tc.percent == 100 {
				if !parked || !until.Equal(f.quota.reset) {
					t.Fatalf("park = %v,%v; want %v,true", until, parked, f.quota.reset)
				}
			} else if ra := issue249RetryAfter(t, resp); parked || ra != zaiThrottleRetryAfterSeconds {
				t.Fatalf("parked=%v Retry-After=%d; want the %ds throttle and no park", parked, ra, zaiThrottleRetryAfterSeconds)
			}
			f.route(t, "w2", tc.wantNick)
			f.route(t, "w1", "a")
		})
	}
}

func TestIssue393_pollingSet(t *testing.T) {
	anthropicSticky := map[string]string{backend.EnvPrefix + "AUTO_BACKEND_A": "cred-a|https://api.anthropic.com"}
	for _, tc := range []struct {
		name        string
		concurrency int
		extra       map[string]string
		setup       func(*testing.T, *issue393Fixture)
		want        []string
	}{
		{"concurrency 1 is sticky only", 1, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "a")
		}, []string{"a"}},
		{"no workers is sticky only", 3, nil, func(*testing.T, *issue393Fixture) {}, []string{"a"}},
		{"unassigned member is not polled", 3, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
		}, []string{"a", "b"}},
		{"shared member is polled once", 2, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			f.route(t, "w3", "a")
			f.route(t, "w4", "b")
		}, []string{"a", "b"}},
		{"disabled assigned member is not polled", 3, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			f.route(t, "w3", "c")
			f.disable(t, "b")
		}, []string{"a", "c"}},
		{"worker at the idle TTL is still live", 3, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			f.clock.advance(workerIdleTTL)
		}, []string{"a", "b"}},
		{"idle-expired worker's member is not polled", 3, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			f.clock.advance(workerIdleTTL + time.Second)
		}, []string{"a"}},
		{"untracked sticky does not hide a z.ai worker member", 2, anthropicSticky, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
		}, []string{"b"}},
		{"all members disabled", 2, nil, func(t *testing.T, f *issue393Fixture) {
			f.route(t, "w1", "a")
			f.route(t, "w2", "b")
			for _, nick := range []string{"a", "b", "c"} {
				f.disable(t, nick)
			}
		}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newIssue393Fixture(t, tc.concurrency, tc.extra)
			tc.setup(t, f)
			active, affinities := f.c.Current(), len(f.c.workerAffinity)
			if got := f.poll(); !slices.Equal(got, tc.want) {
				t.Fatalf("polled %v; want %v", got, tc.want)
			}
			if f.c.Current() != active || len(f.c.workerAffinity) != affinities {
				t.Fatalf("polling changed routing state: active=%q affinities=%v", f.c.Current(), f.c.workerAffinity)
			}
		})
	}

	if _, _, ok := newIssue393Fixture(t, 2, nil).pools.PolledMembers("nope"); ok {
		t.Fatal("PolledMembers(unknown pool) ok = true; want false")
	}
}

// A disabled sticky member is never polled. The pointer moves off it at once
// (issue #407), so its replacement carries the pool's liveness and worker-only
// traffic, which never moves the pointer, keeps the throttle absorb.
func TestIssue393_disabledStickyHandsOverLiveness(t *testing.T) {
	for _, concurrency := range []int{1, 2} {
		t.Run("concurrency="+strconv.Itoa(concurrency), func(t *testing.T) {
			f := newIssue393Fixture(t, concurrency, nil)
			f.disable(t, "a")
			if got := f.c.Current(); got != "b" {
				t.Fatalf("active after disabling a = %q; want b", got)
			}
			// Members present at construction start out marked; drop a's mark
			// so a poll of it would show.
			f.c.mu.Lock()
			delete(f.c.poolLocalSnapshots, "a")
			f.c.mu.Unlock()
			if got := f.poll(); !slices.Equal(got, []string{"b"}) {
				t.Fatalf("polled %v; want the replacement b only", got)
			}
			f.c.mu.Lock()
			_, local := f.c.poolLocalSnapshots["a"]
			f.c.mu.Unlock()
			if local || f.store.Get("a").HasData() {
				t.Fatal("disabled sticky a gained a snapshot or local mark")
			}
			if st := f.pl.Status()["auto"]; st.LastSuccess == nil || st.Stale {
				t.Fatalf("liveness = %+v; want fresh from the replacement", st)
			}
			if got := f.c.Current(); got != "b" {
				t.Fatalf("active = %q; polling must not move the pointer", got)
			}
			resp := statuslessFailure(t, f.c, "b", http.StatusTooManyRequests)
			if _, parked := f.c.exhaustedUntil("b"); parked || issue249RetryAfter(t, resp) != zaiThrottleRetryAfterSeconds {
				t.Fatalf("b parked=%v Retry-After=%q; want an absorbed throttle", parked, resp.Header.Get("Retry-After"))
			}
		})
	}

	t.Run("every other member parked", func(t *testing.T) {
		f := newIssue393Fixture(t, 1, nil)
		f.c.park("b", f.clock.now().Add(2*time.Hour))
		f.c.park("c", f.clock.now().Add(time.Hour))
		f.disable(t, "a")
		if got := f.c.Current(); got != "c" {
			t.Fatalf("active = %q; want the soonest enabled member c", got)
		}
		if got := f.poll(); !slices.Equal(got, []string{"c"}) {
			t.Fatalf("polled %v; want the soonest enabled member c", got)
		}
	})

	t.Run("all disabled ages to stale", func(t *testing.T) {
		f := newIssue393Fixture(t, 1, nil)
		f.poll()
		for _, nick := range []string{"a", "b", "c"} {
			f.disable(t, nick)
		}
		f.clock.advance(poller.StaleAfterIntervals*issue393Interval + time.Second)
		f.poll()
		if st := f.pl.Status()["auto"]; !st.Stale || st.ConsecutiveFailures != 0 {
			t.Fatalf("liveness = %+v; want stale with no recorded failure", st)
		}
	})
}

// Pool liveness is the sticky member's alone: another member's poll neither
// fails a live pool nor refreshes a failing one.
func TestIssue393_livenessFollowsStickyOnly(t *testing.T) {
	f := newIssue393Fixture(t, 2, nil)
	f.route(t, "w1", "a")
	f.route(t, "w2", "b")
	start := f.clock.now()

	f.quota.failing["b"] = true
	f.poll()
	st := f.pl.Status()["auto"]
	if st.LastSuccess == nil || !st.LastSuccess.Equal(start) || st.ConsecutiveFailures != 0 || st.LastError != "" || st.Stale {
		t.Fatalf("after b's failed poll: %+v; want a's clean success", st)
	}
	if log := f.log.String(); !strings.Contains(log, "poller[auto]: b ") || strings.Contains(log, "poller[auto]: a ") {
		t.Fatalf("log = %q; want b's failure named, and only b's", log)
	}

	f.quota.failing = map[string]bool{"a": true}
	for i := 0; i <= poller.StaleAfterIntervals; i++ {
		f.clock.advance(issue393Interval)
		f.poll()
	}
	st = f.pl.Status()["auto"]
	if st.LastSuccess == nil || !st.LastSuccess.Equal(start) || st.ConsecutiveFailures != poller.StaleAfterIntervals+1 || !st.Stale {
		t.Fatalf("after b's successful polls: %+v; want a's failures and staleness", st)
	}
	if got := f.store.Get("b"); !got.AsOf.Equal(f.clock.now()) {
		t.Fatalf("b's snapshot AsOf = %v; want it refreshed at %v", got.AsOf, f.clock.now())
	}
}
