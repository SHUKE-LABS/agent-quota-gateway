package main

import (
	"context"
	"io"
	"net/http"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/persist"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// TestIssue433_reprobeReleaseSurvivesRestart parks one Anthropic seat in two
// pools through real 429s, re-probes it healthy in one, and restarts from the
// state file the persister wrote. Six minutes on, past the snapshot freshness
// that merely hides a park, neither pool may hold the seat out.
func TestIssue433_reprobeReleaseSurvivesRestart(t *testing.T) {
	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_P_BACKEND_X", "sk-ant-oat01-x")
	t.Setenv("AQG_POOL_P_BACKEND_Y", "sk-ant-oat01-y")
	t.Setenv("AQG_POOL_Q_BACKEND_X", "sk-ant-oat01-x")
	t.Setenv("AQG_POOL_Q_BACKEND_Z", "sk-ant-oat01-z")
	now := time.Now()
	upstream, _ := fakeUpstream(t, http.StatusOK,
		unifiedHeaders("allowed", "allowed", 0.01, 0, now.Add(5*time.Hour), now.Add(7*24*time.Hour)))
	registry, err := backend.Load(upstream.URL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	store := quota.NewStore()
	pools := auto.NewPools(registry, store, nil, io.Discard)

	rejected := unifiedHeaders("allowed", "rejected", 0.1, 1, now.Add(5*time.Hour), now.Add(96*time.Hour))
	// Without the top-level reset the park would be the header-less fallback,
	// which already propagates.
	rejected.Set(quota.HeaderUnifiedReset, strconv.FormatInt(now.Add(96*time.Hour).Unix(), 10))
	for _, pool := range []string{"p", "q"} {
		b, _ := registry.ResolveIn(pool, "x")
		resp := observerResp(b, http.StatusTooManyRequests, nil)
		resp.Header = rejected.Clone()
		quotaObserver(store, pools)(resp)
		if err := pools.ModifyResponse(resp); err != nil {
			t.Fatalf("ModifyResponse: %v", err)
		}
		if ps := pools.PersistState()[pool]; ps.Exhausted["x"].IsZero() || len(ps.CredentialPark) != 0 {
			t.Fatalf("setup: pool %s parks = %v %v, want a quota park only", pool, ps.Exhausted, ps.CredentialPark)
		}
	}

	path := filepath.Join(t.TempDir(), "state.json")
	persister := persist.NewPersister(path, func() persist.GatewayState {
		return persist.GatewayState{Pools: pools.PersistState(), Snapshots: store.Snapshot()}
	})
	pools.SetOnMutate(persister.MarkDirty)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan struct{})
	go func() { defer close(done); persister.Run(ctx) }()

	res, status, err := pools.Reprobe(context.Background(), "p", "x", reprobeQuery(store, newReprobeClient(), time.Now))
	if err != nil || status != http.StatusOK || !res.Healthy {
		t.Fatalf("Reprobe = %+v, %d, %v; want healthy 200", res, status, err)
	}
	cancel() // Run flushes once more on the way out
	<-done

	loaded, err := persist.Load(path)
	if err != nil {
		t.Fatalf("persist.Load: %v", err)
	}
	store2 := quota.NewStore()
	for key, snap := range loaded.Snapshots {
		store2.Put(key, snap)
	}
	later := func() time.Time { return now.Add(6 * time.Minute) }
	pools2 := auto.NewPools(registry, store2, later, io.Discard)
	pools2.LoadPersistState(loaded.Pools)
	for _, pool := range []string{"p", "q"} {
		saved, ok := loaded.Pools[pool]
		if !ok {
			t.Fatalf("pool %s missing from the state file", pool)
		}
		if len(saved.Exhausted) != 0 || len(saved.CredentialPark) != 0 {
			t.Errorf("pool %s: state file still parks %v %v", pool, saved.Exhausted, saved.CredentialPark)
		}
		ps, _ := pools2.PoolStatus(pool, store2, nil)
		for _, m := range ps.Members {
			if m.Nick == "x" && (m.Parked || m.Status == "exhausted") {
				t.Errorf("pool %s after restart: x status %q parked %v, want released", pool, m.Status, m.Parked)
			}
		}
	}
}
