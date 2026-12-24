package auto

import (
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/config"
	"github.com/shukebeta/agent-quota-gateway/internal/configfile"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// loadMovePools builds a multi-pool Pools from explicit AQG_POOL_* env, with a
// fixed clock and discarded logs. Ambient pool env is scrubbed first.
func loadMovePools(t *testing.T, clock *fixedClock, env map[string]string) *Pools {
	t.Helper()
	scrubPoolEnv(t)
	for k, v := range env {
		t.Setenv(k, v)
	}
	reg, err := backend.Load(testDefaultBaseURL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	p := NewPools(reg, nil, clock.now, io.Discard)
	p.SetCredentialProbe(rejectingCredentialProbeForTest)
	return p
}

// poolMembers returns the effective-config member nicks for a pool as a set.
func poolMembers(t *testing.T, p *Pools, pool string) map[string]bool {
	t.Helper()
	out := map[string]bool{}
	for _, v := range p.EffectiveConfig() {
		if v.Pool == pool {
			for _, m := range v.Members {
				out[m.Nick] = true
			}
		}
	}
	return out
}

// poolPriority returns the effective priority order for a pool.
func poolPriority(t *testing.T, p *Pools, pool string) []string {
	t.Helper()
	for _, v := range p.EffectiveConfig() {
		if v.Pool == pool {
			return v.Priority
		}
	}
	return nil
}

func newMoveClock() *fixedClock {
	return &fixedClock{t: time.Unix(1_700_000_000, 0).UTC()}
}

// TestMove_plainToPlain moves a subscription between two plain pools: it leaves
// the source, joins the target, and is selectable there.
func TestMove_plainToPlain(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "SRC_BACKEND_B": "cred-b",
		backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
	})

	status, err := p.MoveMember("src", "a", "dst", nil, false)
	if err != nil || status != http.StatusOK {
		t.Fatalf("MoveMember: status=%d err=%v, want 200", status, err)
	}

	if poolMembers(t, p, "src")["a"] {
		t.Errorf("a still present in src after move")
	}
	if !poolMembers(t, p, "dst")["a"] {
		t.Errorf("a not present in dst after move")
	}

	// Selection reflects the new location: with x removed, dst selects a.
	if _, err := p.RemoveMember("dst", "x"); err != nil {
		t.Fatalf("RemoveMember(dst,x): %v", err)
	}
	dst := p.byPool["dst"]
	b, _, exhausted := dst.ResolveAuto()
	if exhausted || b.Nick != "a" {
		t.Errorf("dst ResolveAuto nick=%q exhausted=%v, want a", b.Nick, exhausted)
	}
	if b.Credential != "cred-a" {
		t.Errorf("moved member credential=%q, want cred-a", b.Credential)
	}
}

// TestMove_intoPriorityRequiresPlacement proves a move into a priority pool with
// no existing slot requires an explicit placement that includes the moved nick.
func TestMove_intoPriorityRequiresPlacement(t *testing.T) {
	clock := newMoveClock()
	env := map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_P": "cred-p",
		backend.EnvPrefix + "DST_BACKEND_Q": "cred-q",
		backend.EnvPrefix + "DST_PRIORITY":  "p,q",
	}

	// Missing placement -> 400.
	p := loadMovePools(t, clock, env)
	if status, err := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusBadRequest || err == nil {
		t.Fatalf("missing placement: status=%d err=%v, want 400", status, err)
	}

	// Placement omitting the moved nick -> 400.
	if status, err := p.MoveMember("src", "a", "dst", []string{"p", "q"}, false); status != http.StatusBadRequest || err == nil {
		t.Fatalf("placement without nick: status=%d err=%v, want 400", status, err)
	}

	// Explicit placement including the moved nick -> 200, placed at the top.
	if status, err := p.MoveMember("src", "a", "dst", []string{"a", "p", "q"}, false); status != http.StatusOK || err != nil {
		t.Fatalf("explicit placement: status=%d err=%v, want 200", status, err)
	}
	if got := poolPriority(t, p, "dst"); len(got) == 0 || got[0] != "a" {
		t.Errorf("dst priority=%v, want a first", got)
	}

	// Selection reflects the new location: with p and q disabled, dst selects a.
	if _, err := p.SetMemberDisabled("dst", "p", true); err != nil {
		t.Fatalf("disable p: %v", err)
	}
	if _, err := p.SetMemberDisabled("dst", "q", true); err != nil {
		t.Fatalf("disable q: %v", err)
	}
	dst := p.byPool["dst"]
	b, _, exhausted := dst.ResolveAuto()
	if exhausted || b.Nick != "a" {
		t.Errorf("dst ResolveAuto nick=%q exhausted=%v, want a", b.Nick, exhausted)
	}
}

// TestMove_noReanchor proves the move does not force-switch the target's healthy
// active member; the new order applies on the next selection event.
func TestMove_noReanchor(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_P": "cred-p",
		backend.EnvPrefix + "DST_BACKEND_Q": "cred-q",
		backend.EnvPrefix + "DST_PRIORITY":  "p,q",
	})

	dst := p.byPool["dst"]
	// Anchor dst on p (a healthy active member).
	if b, _, _ := dst.ResolveAuto(); b.Nick != "p" {
		t.Fatalf("dst initial active=%q, want p", b.Nick)
	}

	// Move a into dst at the top of the order.
	if status, err := p.MoveMember("src", "a", "dst", []string{"a", "p", "q"}, false); status != http.StatusOK || err != nil {
		t.Fatalf("MoveMember: status=%d err=%v", status, err)
	}

	// p is still healthy, so it stays active despite a now ranking higher.
	if got := dst.Current(); got != "p" {
		t.Errorf("dst active=%q after move, want p (no surprise re-anchor)", got)
	}
}

// TestMove_overwriteConflict proves a same-nick target with a differing
// credential/base_url returns 409, and force overwrites in place.
func TestMove_overwriteConflict(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_S": "cred-s",
		backend.EnvPrefix + "DST_BACKEND_D": "cred-d",
	})
	// Source carries an added member a (explicit base).
	if status, err := p.AddMember("src", "a", "k1", "https://u1.example", nil); status != http.StatusOK || err != nil {
		t.Fatalf("AddMember src a: status=%d err=%v", status, err)
	}
	// Target already has a under the SAME credential (bijection) but a
	// different base_url — the only legitimate same-nick conflict.
	if status, err := p.AddMember("dst", "a", "k1", "https://u2.example", nil); status != http.StatusOK || err != nil {
		t.Fatalf("AddMember dst a: status=%d err=%v", status, err)
	}

	// Without force -> 409.
	if status, err := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusConflict || err == nil {
		t.Fatalf("conflict move: status=%d err=%v, want 409", status, err)
	}
	// Source untouched by the rejected move.
	if !poolMembers(t, p, "src")["a"] {
		t.Errorf("a missing from src after a rejected move")
	}

	// With force -> 200, target overwritten with the source credential.
	if status, err := p.MoveMember("src", "a", "dst", nil, true); status != http.StatusOK || err != nil {
		t.Fatalf("forced move: status=%d err=%v, want 200", status, err)
	}
	if poolMembers(t, p, "src")["a"] {
		t.Errorf("a still in src after forced move")
	}
	if b, ok := p.byPool["dst"].backendByNickLocked("a"); !ok || b.Credential != "k1" || b.BaseURL != "https://u1.example" {
		t.Errorf("dst a after overwrite = %+v ok=%v, want k1/https://u1.example", b, ok)
	}
}

// TestMove_overwriteMatchSilent proves a same-nick target with matching
// credential + base_url is silently overwritten (no force needed).
func TestMove_overwriteMatchSilent(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_S": "cred-s",
		backend.EnvPrefix + "DST_BACKEND_D": "cred-d",
	})
	if status, err := p.AddMember("src", "a", "k1", "https://u1.example", nil); status != http.StatusOK || err != nil {
		t.Fatalf("AddMember src a: status=%d err=%v", status, err)
	}
	if status, err := p.AddMember("dst", "a", "k1", "https://u1.example", nil); status != http.StatusOK || err != nil {
		t.Fatalf("AddMember dst a: status=%d err=%v", status, err)
	}

	if status, err := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusOK || err != nil {
		t.Fatalf("matching move: status=%d err=%v, want 200 silent", status, err)
	}
	if poolMembers(t, p, "src")["a"] {
		t.Errorf("a still in src after matching move")
	}
	if !poolMembers(t, p, "dst")["a"] {
		t.Errorf("a missing from dst after matching move")
	}
}

// TestMove_staticTarget covers moving onto a same-nick static target: a match
// is a silent no-op (slot preserved). The legacy "differing static target"
// sub-case is gone: the static-config nick↔credential bijection forbids two
// pools from declaring the same nick with different credentials, so a static
// same-nick target with a different credential cannot exist. The "differing"
// conflict is now reachable only via a runtime-added target slot, which
// TestMove_runtimeAddedTarget exercises.
func TestMove_staticTarget(t *testing.T) {
	clock := newMoveClock()

	// Matching static target: both pools declare a with the same credential.
	// The new design treats this as the sharing shape — one account present
	// in two routing contexts — and MoveMember is a silent no-op.
	pMatch := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_A": "cred-a",
	})
	if status, err := pMatch.MoveMember("src", "a", "dst", nil, false); status != http.StatusOK || err != nil {
		t.Fatalf("matching static move: status=%d err=%v, want 200", status, err)
	}
	if poolMembers(t, pMatch, "src")["a"] {
		t.Errorf("a still present in src after matching static move")
	}
	if !poolMembers(t, pMatch, "dst")["a"] {
		t.Errorf("a missing from dst after matching static move")
	}
}

// TestMove_runtimeAddedTarget covers moving onto a same-nick target slot that
// differs only by base_url (the sole legitimate same-nick conflict under the
// nick↔credential bijection): the move needs force=true to overwrite, and a
// plain call returns 409.
func TestMove_runtimeAddedTarget(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
	})

	// Seed "a" in dst under the SAME credential as src (bijection) but a
	// different base_url, so the move is a base_url conflict.
	if status, err := p.AddMember("dst", "a", "cred-a", "https://dst-a.example", nil); status != http.StatusOK || err != nil {
		t.Fatalf("seed AddMember dst a: status=%d err=%v, want 200", status, err)
	}

	if status, _ := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusConflict {
		t.Errorf("differing runtime-added target (no force): status=%d, want 409", status)
	}
	if status, _ := p.MoveMember("src", "a", "dst", nil, true); status != http.StatusOK {
		t.Errorf("differing runtime-added target (force): status=%d, want 200", status)
	}
}

// TestMove_persistsAcrossRestart proves a move into a priority pool (placed
// member) survives a config round-trip restart, including the placement and
// the source member's departure.
func TestMove_persistsAcrossRestart(t *testing.T) {
	clock := newMoveClock()
	env := map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "SRC_BACKEND_B": "cred-b",
		backend.EnvPrefix + "DST_BACKEND_P": "cred-p",
		backend.EnvPrefix + "DST_PRIORITY":  "p",
	}
	p := loadMovePools(t, clock, env)
	if status, err := p.MoveMember("src", "a", "dst", []string{"a", "p"}, false); status != http.StatusOK || err != nil {
		t.Fatalf("MoveMember: status=%d err=%v", status, err)
	}

	// Restart via the config round-trip (operator intent survives; env not re-read).
	p2 := reloadViaConfig(t, p)

	if poolMembers(t, p2, "src")["a"] {
		t.Errorf("a resurfaced in src after restart")
	}
	if !poolMembers(t, p2, "dst")["a"] {
		t.Errorf("a missing from dst after restart")
	}
	if got := poolPriority(t, p2, "dst"); len(got) == 0 || got[0] != "a" {
		t.Errorf("dst priority after restart=%v, want a first", got)
	}
	// a is selectable in dst after restart once p is disabled.
	if _, err := p2.SetMemberDisabled("dst", "p", true); err != nil {
		t.Fatalf("disable p: %v", err)
	}
	if b, _, exhausted := p2.byPool["dst"].ResolveAuto(); exhausted || b.Nick != "a" {
		t.Errorf("dst ResolveAuto after restart nick=%q exhausted=%v, want a", b.Nick, exhausted)
	}
}

// TestMove_errors covers the validation error paths.
func TestMove_errors(t *testing.T) {
	clock := newMoveClock()
	p := loadMovePools(t, clock, map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
	})

	if status, _ := p.MoveMember("nope", "a", "dst", nil, false); status != http.StatusNotFound {
		t.Errorf("unknown source: status=%d, want 404", status)
	}
	if status, _ := p.MoveMember("src", "a", "nope", nil, false); status != http.StatusNotFound {
		t.Errorf("unknown target: status=%d, want 404", status)
	}
	if status, _ := p.MoveMember("src", "a", "src", nil, false); status != http.StatusBadRequest {
		t.Errorf("same source/target: status=%d, want 400", status)
	}
	if status, _ := p.MoveMember("src", "ghost", "dst", nil, false); status != http.StatusBadRequest {
		t.Errorf("missing source member: status=%d, want 400", status)
	}
	// Placement supplied for a plain target is rejected.
	if status, _ := p.MoveMember("src", "a", "dst", []string{"a"}, false); status != http.StatusBadRequest {
		t.Errorf("placement on plain target: status=%d, want 400", status)
	}
}

// assertMemberDisabled checks a member's disabled flag as GET /_gateway/pool
// reports it, both as the boolean and as the status string.
func assertMemberDisabled(t *testing.T, p *Pools, pool, nick string, want bool) {
	t.Helper()
	status, ok := p.PoolStatus(pool, quota.NewStore(), nil)
	if !ok {
		t.Fatalf("PoolStatus(%s): unknown pool", pool)
	}
	for _, m := range status.Members {
		if m.Nick != nick {
			continue
		}
		if m.Disabled != want || (m.Status == "disabled") != want {
			t.Errorf("%s/%s disabled=%v status=%q, want disabled=%v", pool, nick, m.Disabled, m.Status, want)
		}
		return
	}
	t.Errorf("%s missing from pool %s", nick, pool)
}

// TestMove_carriesDisabledIntoNewSlot proves a move into a pool without the
// nick carries the source's disabled flag, in the pool status and in routing
// (issue #396).
func TestMove_carriesDisabledIntoNewSlot(t *testing.T) {
	for _, disabled := range []bool{true, false} {
		t.Run(fmt.Sprintf("disabled=%v", disabled), func(t *testing.T) {
			p := loadMovePools(t, newMoveClock(), map[string]string{
				backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
				backend.EnvPrefix + "SRC_BACKEND_B": "cred-b",
				backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
			})
			if status, err := p.SetMemberDisabled("src", "a", disabled); err != nil {
				t.Fatalf("SetMemberDisabled: status=%d err=%v", status, err)
			}
			if status, err := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusOK || err != nil {
				t.Fatalf("MoveMember: status=%d err=%v, want 200", status, err)
			}
			assertMemberDisabled(t, p, "dst", "a", disabled)

			// With x out of rotation, a is the only member left to route to.
			if status, err := p.SetMemberDisabled("dst", "x", true); err != nil {
				t.Fatalf("disable x: status=%d err=%v", status, err)
			}
			b, _, exhausted := p.byPool["dst"].ResolveAuto()
			if exhausted != disabled {
				t.Errorf("dst exhausted=%v (nick=%q), want %v", exhausted, b.Nick, disabled)
			}
			if !disabled && b.Nick != "a" {
				t.Errorf("dst selected %q, want a", b.Nick)
			}
		})
	}
}

// TestMove_existingSlotKeepsDisabled proves a move onto an existing same-nick
// slot keeps that slot's disabled flag whatever the source's is. force confirms
// a different base_url and nothing else (issue #396).
func TestMove_existingSlotKeepsDisabled(t *testing.T) {
	for _, force := range []bool{false, true} {
		for _, srcDisabled := range []bool{false, true} {
			for _, dstDisabled := range []bool{false, true} {
				t.Run(fmt.Sprintf("force=%v/src=%v/dst=%v", force, srcDisabled, dstDisabled), func(t *testing.T) {
					const srcURL = "https://u1.example"
					dstURL := srcURL
					if force {
						dstURL = "https://u2.example"
					}
					p := loadMovePools(t, newMoveClock(), map[string]string{
						backend.EnvPrefix + "SRC_BACKEND_A": "cred-a|" + srcURL,
						backend.EnvPrefix + "DST_BACKEND_A": "cred-a|" + dstURL,
						backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
					})
					if _, err := p.SetMemberDisabled("src", "a", srcDisabled); err != nil {
						t.Fatalf("set src flag: %v", err)
					}
					if _, err := p.SetMemberDisabled("dst", "a", dstDisabled); err != nil {
						t.Fatalf("set dst flag: %v", err)
					}
					if status, err := p.MoveMember("src", "a", "dst", nil, force); status != http.StatusOK || err != nil {
						t.Fatalf("MoveMember: status=%d err=%v, want 200", status, err)
					}
					assertMemberDisabled(t, p, "dst", "a", dstDisabled)
					if b, ok := p.CurrentRegistry().ResolveIn("dst", "a"); !ok || b.BaseURL != srcURL {
						t.Errorf("dst a base_url=%q ok=%v, want %s", b.BaseURL, ok, srcURL)
					}
				})
			}
		}
	}
}

// TestMove_disabledSurvivesConfigFile proves the carried flag reaches aqg.json
// and comes back from it, through the real marshal, write and load path
// (issue #396).
func TestMove_disabledSurvivesConfigFile(t *testing.T) {
	p := loadMovePools(t, newMoveClock(), map[string]string{
		backend.EnvPrefix + "SRC_BACKEND_A": "cred-a",
		backend.EnvPrefix + "DST_BACKEND_X": "cred-x",
	})
	if _, err := p.SetMemberDisabled("src", "a", true); err != nil {
		t.Fatalf("disable src a: %v", err)
	}
	if status, err := p.MoveMember("src", "a", "dst", nil, false); status != http.StatusOK || err != nil {
		t.Fatalf("MoveMember: status=%d err=%v, want 200", status, err)
	}

	cfg, err := config.Build(config.Inputs{AnthropicBaseURL: testDefaultBaseURL})
	if err != nil {
		t.Fatalf("config.Build: %v", err)
	}
	data, err := configfile.Marshal(cfg, p.CurrentRegistry())
	if err != nil {
		t.Fatalf("Marshal: %v", err)
	}
	path := filepath.Join(t.TempDir(), "aqg.json")
	if err := configfile.WriteAtomic(path, data); err != nil {
		t.Fatalf("WriteAtomic: %v", err)
	}
	_, reg, err := configfile.LoadFile(path)
	if err != nil {
		t.Fatalf("LoadFile: %v", err)
	}
	if b, ok := reg.ResolveIn("dst", "a"); !ok || !b.Disabled {
		t.Errorf("dst a after reload: ok=%v disabled=%v, want a disabled member", ok, b.Disabled)
	}
	if b, ok := reg.ResolveIn("dst", "x"); !ok || b.Disabled {
		t.Errorf("dst x after reload: ok=%v disabled=%v, want an enabled member", ok, b.Disabled)
	}
}
