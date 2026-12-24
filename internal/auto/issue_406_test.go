package auto

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/poller"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// issue406Provider is one production poller provider, addressed by its real
// base URL so the tests exercise the real registry entry.
type issue406Provider struct {
	name    string
	baseURL string
	healthy string // quota body with capacity left, resets far in the future
}

var (
	issue406Ark = issue406Provider{"ark", "https://ark.cn-beijing.volces.com/api/coding",
		`{"Result":{"QuotaUsage":[{"Level":"session","Percent":10,"ResetTimestamp":4102444800}]}}`}
	issue406Zai = issue406Provider{"z.ai", "https://api.z.ai/api/anthropic",
		`{"data":{"limits":[{"type":"TOKENS_LIMIT","percentage":10,"nextResetTime":4102444800000}]}}`}
	issue406MiniMaxi = issue406Provider{"minimaxi", "https://api.minimaxi.com/anthropic",
		`{"model_remains":[{"current_interval_remaining_percent":90,"end_time":4102444800000}]}`}
)

type issue406RoundTrip func(*http.Request) (*http.Response, error)

func (f issue406RoundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// issue406Pools builds pools a and b sharing nick ccz on prov. Every quota
// query answers 200 with body, without leaving the process.
func issue406Pools(t *testing.T, prov issue406Provider, body string) (*Pools, *quota.Store, *fixedClock) {
	t.Helper()
	t.Setenv("VOLC_ACCESSKEY", "test-ak")
	t.Setenv("VOLC_SECRETKEY", "test-sk")
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	store := quota.NewStore()
	p := reprobePools(t, clock, store, prov.baseURL)
	client := &http.Client{Transport: issue406RoundTrip(func(r *http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Request: r,
			Body: io.NopCloser(strings.NewReader(body))}, nil
	})}
	for _, c := range p.byPool {
		c.SetProbeHTTPClient(client)
	}
	return p, store, clock
}

func issue406Reject(t *testing.T, p *Pools, pool, nick string) *http.Response {
	t.Helper()
	b, ok := p.CurrentRegistry().ResolveIn(pool, nick)
	if !ok {
		t.Fatalf("no %s/%s", pool, nick)
	}
	resp := respAuth(b, http.StatusUnauthorized)
	if err := p.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	return resp
}

func issue406WantParked(t *testing.T, p *Pools, store *quota.Store, pool string, want bool) {
	t.Helper()
	ps, _ := p.PoolStatus(pool, store, nil)
	if got := memberParked_(ps, "ccz"); got != want {
		t.Errorf("pool %s: ccz parked = %v, want %v", pool, got, want)
	}
}

// issue406Releases are the two automatic/operator paths a healthy quota answer
// takes. Each returns whether the path reported ccz as recovered in pool a.
var issue406Releases = map[string]func(*testing.T, *Pools) bool{
	"recovery probe": func(t *testing.T, p *Pools) bool {
		return p.byPool["a"].tryRecoverParked() == "ccz"
	},
	"operator reprobe": func(t *testing.T, p *Pools) bool {
		res, status, err := p.Reprobe(context.Background(), "a", "ccz",
			func(ctx context.Context, b backend.Backend) (quota.Snapshot, error) {
				c := p.byPool["a"]
				return poller.Probe(ctx, b, c.probeHTTPClient, c.now)
			})
		if err != nil || status != http.StatusOK {
			t.Fatalf("Reprobe = %d, %v", status, err)
		}
		return res.Healthy
	},
}

// TestIssue406_healthyQuotaOnAuthPark: a healthy quota answer releases a 401
// park only when the quota query was made with the member's credential.
func TestIssue406_healthyQuotaOnAuthPark(t *testing.T) {
	for _, tc := range []struct {
		prov     issue406Provider
		released bool
	}{{issue406Ark, false}, {issue406Zai, true}, {issue406MiniMaxi, true}} {
		for path, release := range issue406Releases {
			t.Run(tc.prov.name+"/"+path, func(t *testing.T) {
				p, store, _ := issue406Pools(t, tc.prov, tc.prov.healthy)
				issue406Reject(t, p, "a", "ccz")
				before := p.byPool["a"].exhausted["ccz"]

				if got := release(t, p); got != tc.released {
					t.Errorf("reported recovered = %v, want %v", got, tc.released)
				}
				issue406WantParked(t, p, store, "a", !tc.released)
				issue406WantParked(t, p, store, "b", !tc.released)
				if after, ok := p.byPool["a"].exhausted["ccz"]; !tc.released && (!ok || !after.Equal(before)) {
					t.Errorf("exhausted mirror = %v (present %v), want %v kept", after, ok, before)
				}

				if !tc.released {
					p.byPool["a"].ClearExhaustedNick("ccz")
					issue406WantParked(t, p, store, "a", false)
					issue406WantParked(t, p, store, "b", false)
				}
			})
		}
	}
}

// TestIssue406_arkQuotaParkStillReleased: only auth parks are spared.
func TestIssue406_arkQuotaParkStillReleased(t *testing.T) {
	for path, release := range issue406Releases {
		t.Run(path, func(t *testing.T) {
			p, store, clock := issue406Pools(t, issue406Ark, issue406Ark.healthy)
			p.byPool["a"].record429WithSource("ccz", clock.now().Add(5*time.Hour), true, true)
			issue406WantParked(t, p, store, "b", true)
			if !release(t, p) {
				t.Error("quota park not reported recovered")
			}
			issue406WantParked(t, p, store, "a", false)
			issue406WantParked(t, p, store, "b", false)
		})
	}
}

// TestIssue406_independentQuotaRecordReleased: a quota record whose reset
// differs from the auth park's is dropped while the auth park stays.
func TestIssue406_independentQuotaRecordReleased(t *testing.T) {
	for path, release := range issue406Releases {
		t.Run(path, func(t *testing.T) {
			p, store, clock := issue406Pools(t, issue406Ark, issue406Ark.healthy)
			p.byPool["a"].record429("ccz", clock.now().Add(3*time.Hour))
			issue406Reject(t, p, "b", "ccz")
			if release(t, p) {
				t.Error("reported recovered while the auth park remains")
			}
			if reset, ok := p.byPool["a"].exhausted["ccz"]; ok {
				t.Errorf("quota record %v kept, want released", reset)
			}
			issue406WantParked(t, p, store, "a", true)
		})
	}
}

// issue406Diverged leaves pool a with a later-reset quota park and pool b with
// its own auth park for the same nick: parks copy across pools only when their
// reset is later, so b's rejection never replaces a's record.
func issue406Diverged(t *testing.T, prov issue406Provider) (*Pools, *quota.Store) {
	t.Helper()
	p, store, clock := issue406Pools(t, prov, prov.healthy)
	p.byPool["a"].record429WithSource("ccz", clock.now().Add(7*time.Hour), true, true)
	issue406Reject(t, p, "b", "ccz")
	if p.byPool["a"].credentialPark["ccz"].authRejected || !p.byPool["b"].credentialPark["ccz"].authRejected {
		t.Fatal("setup: want a quota park in a and an auth park in b")
	}
	return p, store
}

// TestIssue406_quotaReleaseSparesSiblingAuthPark: releasing one pool's quota
// park on quota evidence must not drop a sibling's auth park.
func TestIssue406_quotaReleaseSparesSiblingAuthPark(t *testing.T) {
	for path, release := range issue406Releases {
		t.Run(path, func(t *testing.T) {
			p, store := issue406Diverged(t, issue406Ark)
			release(t, p)
			issue406WantParked(t, p, store, "a", false)
			issue406WantParked(t, p, store, "b", true)
		})
	}
	// A quota reset arriving proves nothing about the key on any provider.
	t.Run("noteRecovered", func(t *testing.T) {
		p, store := issue406Diverged(t, issue406Zai)
		p.byPool["a"].noteRecovered("ccz")
		issue406WantParked(t, p, store, "a", false)
		issue406WantParked(t, p, store, "b", true)
	})
	t.Run("operator clear releases both", func(t *testing.T) {
		p, store := issue406Diverged(t, issue406Ark)
		p.byPool["a"].ClearExhaustedNick("ccz")
		issue406WantParked(t, p, store, "a", false)
		issue406WantParked(t, p, store, "b", false)
	})
}

// TestIssue406_arkDryPoolForwards401: with every Ark key rejected, a healthy
// quota probe must not turn the 401 into a retryable 503 on a dead member.
func TestIssue406_arkDryPoolForwards401(t *testing.T) {
	p, _, _ := issue406Pools(t, issue406Ark, issue406Ark.healthy)
	if resp := issue406Reject(t, p, "a", "ccz"); resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("first rejection = %d, want 503 failover", resp.StatusCode)
	}
	if resp := issue406Reject(t, p, "a", "a2"); resp.StatusCode != http.StatusUnauthorized {
		t.Errorf("dry pool answered %d, want the upstream 401", resp.StatusCode)
	}
}

// TestIssue406_zaiErrorBodyKeepsPark: a revoked z.ai key gets 200 with the
// failure in the body, which is no healthy quota answer.
func TestIssue406_zaiErrorBodyKeepsPark(t *testing.T) {
	p, store, _ := issue406Pools(t, issue406Zai, `{"code":401,"msg":"token expired or incorrect","success":false}`)
	issue406Reject(t, p, "a", "ccz")
	if got := p.byPool["a"].tryRecoverParked(); got != "" {
		t.Errorf("tryRecoverParked = %q, want none", got)
	}
	issue406WantParked(t, p, store, "a", true)
}
