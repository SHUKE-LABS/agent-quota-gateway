// Package persist handles atomic read/write of gateway state across restarts.
//
// GatewayState is the on-disk JSON record for per-pool routing observations
// (sticky nick, exhausted map, worker affinities and allocation cursor) and
// per-backend quota snapshots. Operator intent lives in aqg.json. A single
// Persister goroutine debounces writes so the proxy hot path is never blocked
// on I/O — callers just call MarkDirty() (non-blocking channel send) and the
// persister coalesces flushes at most once per 200ms.
//
// Atomic write is temp-file + rename at mode 0600 so a crash mid-write never
// leaves a torn JSON. The state file contains no credentials. A missing or
// unparseable state file logs and starts fresh rather than failing startup.
package persist

import (
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"

	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/debounce"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

// GatewayState is the complete on-disk JSON record. It holds pure runtime
// observation only (issue #198): per-pool sticky/exhausted routing state,
// worker affinities and allocation cursors, and per-backend quota snapshots.
// Operator intent (members, credentials,
// priority, disabled, runtime-created pools) lives in the config file now, not
// here. A pre-#198 state file's `config` / `added_pools` keys are ignored on
// load (the bootstrap migration reads them separately, once).
type GatewayState struct {
	Pools     map[string]auto.PoolPersistState `json:"pools"`
	Snapshots map[string]quota.Snapshot        `json:"snapshots"`
}

// Load reads the state file at path. A missing file returns an empty
// GatewayState (first start). An unparseable file logs and also returns
// empty. Any other I/O error is returned to the caller.
func Load(path string) (GatewayState, error) {
	if path == "" {
		return GatewayState{}, nil
	}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, fs.ErrNotExist) {
			return GatewayState{}, nil
		}
		return GatewayState{}, err
	}
	var s GatewayState
	if err := json.Unmarshal(data, &s); err != nil {
		fmt.Fprintf(os.Stderr, "persist: ignoring unparseable state file %q: %v\n", path, err)
		return GatewayState{}, nil
	}
	return s, nil
}

// Persister coalesces state writes with a debounce window. Build with
// NewPersister; call Run in a goroutine sharing the shutdown context. The
// debounced-flush loop itself lives in internal/debounce (shared with
// configfile.Writer, issue #210).
type Persister struct {
	path    string
	snapFn  func() GatewayState
	flusher *debounce.Flusher
}

// NewPersister returns a Persister that writes to path using snapFn to
// capture the current state. snapFn is called from the Run goroutine
// (not from MarkDirty), so it must be safe for concurrent use with the
// objects it reads. When path is empty the persister is a no-op.
func NewPersister(path string, snapFn func() GatewayState) *Persister {
	p := &Persister{
		path:   path,
		snapFn: snapFn,
	}
	p.flusher = debounce.New(path != "", debounce.DefaultDebounce, p.flush)
	return p
}

// MarkDirty signals that state has changed. The call is non-blocking: if
// a flush is already pending it is absorbed. Safe to call while holding
// any unrelated lock. No-op when path is empty.
func (p *Persister) MarkDirty() { p.flusher.MarkDirty() }

// Run drives the debounced flush loop until ctx is done, then performs one
// final flush so any state observed up to context cancellation is persisted.
// Callers cancel this context after the HTTP server drains, so state written
// during the shutdown grace window is still captured (issue #201).
func (p *Persister) Run(ctx interface{ Done() <-chan struct{} }) { p.flusher.Run(ctx) }

// flush atomically writes the current state to disk. A returned error
// makes the debounce loop retry (issue #423).
func (p *Persister) flush() error {
	state := p.snapFn()
	data, err := json.Marshal(state)
	if err != nil {
		fmt.Fprintf(os.Stderr, "persist: marshal: %v\n", err)
		return err
	}
	tmp := p.path + ".tmp"
	if err := os.WriteFile(tmp, data, 0600); err != nil {
		fmt.Fprintf(os.Stderr, "persist: write %q: %v\n", tmp, err)
		return err
	}
	if err := os.Rename(tmp, p.path); err != nil {
		fmt.Fprintf(os.Stderr, "persist: rename %q -> %q: %v\n", tmp, p.path, err)
		_ = os.Remove(tmp)
		return err
	}
	return nil
}
