package auto

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

const (
	issue394OldCred = "cred-a"
	issue394NewCred = "rotated-a-secret"
)

func issue394Pools(t *testing.T, probe CredentialProbe) (*Pools, *fixedClock, *strings.Builder) {
	t.Helper()
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	logs := &strings.Builder{}
	p := NewPools(testRegistry(t, "a", "b"), nil, clock.now, logs)
	p.SetCredentialProbe(probe)
	return p, clock, logs
}

func issue394Member(t *testing.T, p *Pools, pool, nick string) backend.Backend {
	t.Helper()
	b, ok := p.CurrentRegistry().ResolveIn(pool, nick)
	if !ok {
		t.Fatalf("member %s/%s not found", pool, nick)
	}
	return b
}

func issue394Rotate(t *testing.T, p *Pools, pool, cred string) {
	t.Helper()
	if status, err := p.UpsertMember(pool, "a", cred, "", nil); status != http.StatusOK || err != nil {
		t.Fatalf("upsert: status=%d err=%v, want 200", status, err)
	}
}

// issue394Reject sends a 401 for b through the response path and returns the
// client-visible status and body.
func issue394Reject(t *testing.T, p *Pools, b backend.Backend) (int, string) {
	t.Helper()
	resp := authResponse(b, http.StatusUnauthorized)
	if err := p.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	return resp.StatusCode, readBody(t, resp)
}

func issue394Status(t *testing.T, p *Pools, pool, nick string) MemberStatus {
	t.Helper()
	ps, ok := p.PoolStatus(pool, quota.NewStore(), nil)
	if !ok {
		t.Fatalf("pool %s not found", pool)
	}
	for _, m := range ps.Members {
		if m.Nick == nick {
			return m
		}
	}
	t.Fatalf("member %s/%s not in status", pool, nick)
	return MemberStatus{}
}

func issue394AssertStaleAnswer(t *testing.T, status int, body string) {
	t.Helper()
	if status != http.StatusUnauthorized || !strings.Contains(body, `"credential_verdict":"inconclusive"`) {
		t.Errorf("stale 401 answer=%d %q, want the original 401 with the inconclusive diagnostic", status, body)
	}
}

func issue394AssertUnparked(t *testing.T, p *Pools) {
	t.Helper()
	if m := issue394Status(t, p, "auto", "a"); m.Parked || m.ExhaustedUntil != nil {
		t.Errorf("a parked=%v exhausted_until=%v, want unparked", m.Parked, m.ExhaustedUntil)
	}
	st := p.PersistState()["auto"]
	if _, ok := st.CredentialPark["a"]; ok {
		t.Errorf("persisted credential park for a survives: %+v", st.CredentialPark)
	}
	if _, ok := st.Exhausted["a"]; ok {
		t.Errorf("persisted exhausted entry for a survives: %+v", st.Exhausted)
	}
}

func TestRotationReleasesAuthPark(t *testing.T) {
	p, _, _ := issue394Pools(t, rejectingCredentialProbe)
	if status, _ := issue394Reject(t, p, issue394Member(t, p, "auto", "a")); status != http.StatusServiceUnavailable {
		t.Fatalf("confirmed 401 answered %d, want switch 503", status)
	}
	if !issue394Status(t, p, "auto", "a").Parked {
		t.Fatal("a not parked by its confirmed 401; the test would prove nothing")
	}
	mutations := 0
	p.SetOnMutate(func() { mutations++ })

	issue394Rotate(t, p, "auto", issue394NewCred)

	issue394AssertUnparked(t, p)
	if mutations == 0 {
		t.Error("rotation did not signal a state write; the released park would survive a restart")
	}
	// Take b away: only a selectable a can answer.
	if _, err := p.SetMemberDisabled("auto", "b", true); err != nil {
		t.Fatalf("disable b: %v", err)
	}
	if got, _, _, exhausted := p.Route("auto"); exhausted || got.Nick != "a" || got.Credential != issue394NewCred {
		t.Errorf("route nick=%q exhausted=%v, want a on its new credential", got.Nick, exhausted)
	}
}

// With every member auth-parked the pointer can rest on a parked one; rotation
// must move it to the member it just made healthy.
func TestRotationReanchorsDryPool(t *testing.T) {
	p, _, _ := issue394Pools(t, rejectingCredentialProbe)
	issue394Reject(t, p, issue394Member(t, p, "auto", "b"))
	issue394Reject(t, p, issue394Member(t, p, "auto", "a"))
	p.byPool["auto"].mu.Lock()
	p.byPool["auto"].curNick = "b"
	p.byPool["auto"].mu.Unlock()

	issue394Rotate(t, p, "auto", issue394NewCred)

	if got, _ := p.Current("auto"); got.Nick != "a" {
		t.Errorf("active=%q after rotating a, want a", got.Nick)
	}
}

func TestRotationKeepsQuotaPark(t *testing.T) {
	p, clock, _ := issue394Pools(t, rejectingCredentialProbe)
	if err := p.ModifyResponse(resp429(issue394Member(t, p, "auto", "a"), clock, 2*time.Hour)); err != nil {
		t.Fatalf("ModifyResponse 429: %v", err)
	}
	before := issue394Status(t, p, "auto", "a")
	if !before.Parked {
		t.Fatal("a not parked by its 429; the test would prove nothing")
	}

	issue394Rotate(t, p, "auto", issue394NewCred)

	after := issue394Status(t, p, "auto", "a")
	if !after.Parked || after.ExhaustedUntil == nil || !after.ExhaustedUntil.Equal(*before.ExhaustedUntil) {
		t.Errorf("quota park after rotation=%v until %v, want kept until %v", after.Parked, after.ExhaustedUntil, before.ExhaustedUntil)
	}
}

// Both parks coexist when a pool holds its own precise 429 park and a sibling's
// auth park is propagated in. Once the sibling drops the nick, it can rotate.
func TestRotationKeepsQuotaParkBesideAuthPark(t *testing.T) {
	clock := &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "ONE_BACKEND_A": issue394OldCred,
		backend.EnvPrefix + "ONE_BACKEND_B": "cred-b",
		backend.EnvPrefix + "TWO_BACKEND_A": issue394OldCred,
		backend.EnvPrefix + "TWO_BACKEND_C": "cred-c",
	})
	quotaReset := clock.now().Add(2 * time.Hour)
	if err := p.ModifyResponse(resp429(issue394Member(t, p, "one", "a"), clock, 2*time.Hour)); err != nil {
		t.Fatalf("ModifyResponse 429: %v", err)
	}
	issue394Reject(t, p, issue394Member(t, p, "two", "a"))
	st := p.PersistState()["one"]
	if !st.CredentialPark["a"].AuthRejected || !st.Exhausted["a"].Equal(quotaReset) {
		t.Fatalf("setup did not produce both parks: %+v", st)
	}
	if _, err := p.RemoveMember("two", "a"); err != nil {
		t.Fatalf("remove two/a: %v", err)
	}

	issue394Rotate(t, p, "one", issue394NewCred)

	st = p.PersistState()["one"]
	if _, ok := st.CredentialPark["a"]; ok {
		t.Errorf("auth park survives rotation: %+v", st.CredentialPark)
	}
	if m := issue394Status(t, p, "one", "a"); !m.Parked || m.ExhaustedUntil == nil || !m.ExhaustedUntil.Equal(quotaReset) {
		t.Errorf("quota park after rotation=%v until %v, want kept until %v", m.Parked, m.ExhaustedUntil, quotaReset)
	}
}

func TestSameCredentialUpsertKeepsAuthPark(t *testing.T) {
	p, _, _ := issue394Pools(t, rejectingCredentialProbe)
	issue394Reject(t, p, issue394Member(t, p, "auto", "a"))
	before := p.PersistState()["auto"].CredentialPark["a"]

	issue394Rotate(t, p, "auto", issue394OldCred)

	if after := p.PersistState()["auto"].CredentialPark["a"]; !after.AuthRejected || after != before {
		t.Errorf("identical upsert changed the auth park: before=%+v after=%+v", before, after)
	}
}

func TestLateOldCredential401DoesNotPark(t *testing.T) {
	p, _, _ := issue394Pools(t, rejectingCredentialProbe)
	old := issue394Member(t, p, "auto", "a")
	issue394Rotate(t, p, "auto", issue394NewCred)

	status, body := issue394Reject(t, p, old)

	issue394AssertStaleAnswer(t, status, body)
	issue394AssertUnparked(t, p)
}

// A park written for a member that already left would outlive its re-add with a
// repaired credential, because reconcile prunes only absent nicks.
func TestLate401AfterRemovalDoesNotParkReaddedMember(t *testing.T) {
	p, _, _ := issue394Pools(t, rejectingCredentialProbe)
	old := issue394Member(t, p, "auto", "a")
	if _, err := p.RemoveMember("auto", "a"); err != nil {
		t.Fatalf("remove a: %v", err)
	}
	status, body := issue394Reject(t, p, old)
	issue394AssertStaleAnswer(t, status, body)
	if _, err := p.UpsertMember("auto", "a", issue394NewCred, "https://a.example", nil); err != nil {
		t.Fatalf("re-add a: %v", err)
	}
	issue394AssertUnparked(t, p)
}

// The rotation lands while the old credential's probe is in flight. Meanwhile
// the new credential's own 401 must get its own probe, not join the old one.
func TestRotationDuringProbe(t *testing.T) {
	for _, tc := range []struct {
		name       string
		newVerdict CredentialVerdict
		wantParked bool
	}{
		{"new credential works", CredentialAccepted, false},
		{"new credential rejected", CredentialRejected, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			p, _, _ := issue394Pools(t, func(_ context.Context, b backend.Backend) CredentialVerdict {
				if b.Credential == issue394OldCred {
					close(entered)
					<-release
					return CredentialRejected
				}
				return tc.newVerdict
			})
			old := issue394Member(t, p, "auto", "a")
			resp := authResponse(old, http.StatusUnauthorized)
			done := make(chan error, 1)
			go func() { done <- p.ModifyResponse(resp) }()
			<-entered

			issue394Rotate(t, p, "auto", issue394NewCred)

			// Bounded so that joining the blocked old probe fails, not hangs.
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			fresh := authResponse(issue394Member(t, p, "auto", "a"), http.StatusUnauthorized)
			fresh.Request = fresh.Request.WithContext(backend.WithBackend(ctx, issue394Member(t, p, "auto", "a")))
			if err := p.ModifyResponse(fresh); err != nil {
				t.Errorf("new-credential ModifyResponse: %v", err)
			}
			afterNew := p.PersistState()["auto"].CredentialPark["a"]
			if afterNew.AuthRejected != tc.wantParked {
				t.Errorf("after the new credential's 401 parked=%v, want %v", afterNew.AuthRejected, tc.wantParked)
			}

			close(release)
			if err := <-done; err != nil {
				t.Fatalf("old-credential ModifyResponse: %v", err)
			}
			issue394AssertStaleAnswer(t, resp.StatusCode, readBody(t, resp))
			if after := p.PersistState()["auto"].CredentialPark["a"]; after != afterNew {
				t.Errorf("old credential's verdict changed the park: before=%+v after=%+v", afterNew, after)
			}
		})
	}
}

// No time passes between the two 401s, so a verdict cached by nick alone would
// answer for the new credential and leave a dead member in rotation.
func TestNewCredential401ParksDespiteCachedOldVerdict(t *testing.T) {
	for _, oldVerdict := range []CredentialVerdict{CredentialAccepted, CredentialInconclusive} {
		t.Run(oldVerdict.String(), func(t *testing.T) {
			p, _, logs := issue394Pools(t, func(_ context.Context, b backend.Backend) CredentialVerdict {
				if b.Credential == issue394OldCred {
					return oldVerdict
				}
				return CredentialRejected
			})
			old := issue394Member(t, p, "auto", "a")
			_, oldBody := issue394Reject(t, p, old)
			issue394AssertUnparked(t, p)
			issue394Rotate(t, p, "auto", issue394NewCred)

			status, newBody := issue394Reject(t, p, issue394Member(t, p, "auto", "a"))

			if status != http.StatusServiceUnavailable || !issue394Status(t, p, "auto", "a").Parked {
				t.Errorf("new credential's confirmed 401 answered %d parked=%v, want 503 and parked", status, issue394Status(t, p, "auto", "a").Parked)
			}
			if got, _, _, exhausted := p.Route("auto"); exhausted || got.Nick != "b" {
				t.Errorf("route=%q exhausted=%v, want failover to b", got.Nick, exhausted)
			}

			_, staleBody := issue394Reject(t, p, old)
			state, err := json.Marshal(p.PersistState())
			if err != nil {
				t.Fatalf("marshal state: %v", err)
			}
			for where, text := range map[string]string{
				"log": logs.String(), "state": string(state),
				"old response": oldBody, "new response": newBody, "stale response": staleBody,
			} {
				for _, cred := range []string{issue394OldCred, issue394NewCred} {
					if strings.Contains(text, cred) {
						t.Errorf("%s leaks credential %q: %s", where, cred, text)
					}
				}
			}
		})
	}
}
