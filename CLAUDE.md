# CLAUDE.md

This file provides guidance to Claude Code (claude.ai/code) when working with code in this repository.

## Project

Loopback-only reverse proxy for opaque HTTP/SSE APIs, including Anthropic
Messages and OpenAI-compatible Responses. Single Go binary (Go 1.24,
**stdlib only — no third-party deps**). The gateway owns every upstream
credential; clients address a **pool** by name and the gateway auto-rotates
within it. Full context lives in `README.md` (~1500 lines, authoritative on
behavior).

## Commands

```bash
go build -o agent-quota-gateway ./cmd/agent-quota-gateway           # build
go vet ./...                                                        # lint
go test -race ./...                                                 # full suite
go test -race ./internal/auto -run TestResolveAuto_stickyWhileHealthy   # one test
```

CI (`.github/workflows/ci.yml`) runs `gofmt -l .` (fails if non-empty),
then `go build ./... && go vet ./... && go test -race ./...` on PRs and
pushes to `main`; the suite is race-clean by design. A release tag is
auto-generated on every push to main (`scripts/release-tag`,
`lib/release.sh`). With the repository variable `RELEASE_CHANNELS=true`, a merge
publishes to npm `beta` and a daily run promotes `latest` (README "Releasing").

Run locally (env path keeps zero credentials on disk):

```bash
AQG_POOL_AUTO_BACKEND_A=sk-ant-oat... AQG_POOL_AUTO_BACKEND_B=sk-ant-oat... \
  ./agent-quota-gateway
# point Claude Code at it — ANTHROPIC_AUTH_TOKEN carries the pool name:
ANTHROPIC_BASE_URL=http://127.0.0.1:8080 ANTHROPIC_AUTH_TOKEN=auto claude
```

Deploy (builds a static `linux/amd64` binary + systemd unit, installs over
ssh; never overwrites the remote env file):

```bash
scripts/deploy.sh <ssh-host>            # unit + env template live in deploy/
```

## Config sources

Precedence: `--config` flag > `AQG_CONFIG` env > `./aqg.json` (must be
0600) > environment vars (`internal/configfile.Resolve`). The JSON file is
an opt-in alternative for operators; `aqg.sample.json` shows the shape.

Env grammar (`internal/backend`):

- `AQG_POOL_<POOL>_BASE_URL=<upstream>` — pool default upstream
- `AQG_POOL_<POOL>_BACKEND_<NICK>=<cred>[|<url>]` — a member; `|<url>` overrides the pool's upstream
- `AQG_POOL_<POOL>_PRIORITY=<nick>,<nick>` — optional declared order; unlisted members follow sorted nick order, and an undeclared pool uses sorted nick order throughout
- `AQG_POOL_<POOL>_CONCURRENCY=<int>` — namespaced worker concurrency; defaults to 1

Pool/nick names are normalized (lowercased, `_`→`-`): `AQG_POOL_Z_AI_BACKEND_KEY_A`
is pool `z-ai`, member `key-a`, selected by sending `z-ai` as the bearer token.
A **member nick** is the subscription/account identity and shared quota key.
A **worker nickname** is the stable routing identity in `/_aqg/w/...`, including
the worker nick used by mat; it is not a member nick.
There is deliberately no protocol field or protocol environment marker.
Anthropic-facing and Responses-facing clients select separate pool names;
the gateway does not infer application class from credentials, hosts, or
payloads.

Listen/behavior vars: `ANTHROPIC_BASE_URL` (upstream, default
api.anthropic.com), `LISTEN_ADDR` (loopback, default 127.0.0.1:8080),
`SHARED_LISTEN_ADDR` (non-loopback overlay/IP address, e.g. Tailscale or
OpenVPN — opt into shared mode; mutually exclusive with `LISTEN_ADDR`),
`SHARED_WRITE_ALLOW` (IP/CIDR list allowed to send non-GET `/_gateway/*`
writes, plus loopback; peer address only, never forwarded headers — issue
#349),
`AQG_STATE_FILE` / `$STATE_DIRECTORY`
(persistence). `AQG_DEBUG_LOG_REQUESTS=1` seeds the inbound/outbound request
dump (`internal/reqlog`, credentials redacted) on first bootstrap only; the
live toggle is `aqg.json`'s `debug.log_requests` via `POST /_gateway/debug`
(issue #301).

## Architecture

### Request flow

1. `backend.WorkerNamespaceMiddleware` strips an optional
   `/_aqg/w/<worker-nickname>` prefix before ServeMux and request logging,
   preserving the escaped API path suffix and query. It carries the worker
   nickname only in request context.
2. Client sends `Authorization: Bearer <pool>` (Claude Code puts
   `ANTHROPIC_AUTH_TOKEN` there). `backend.Middleware` extracts the
   selector (falls back to `X-Api-Key`), normalizes it, and calls
   `auto.Pools.RouteWorker` for namespaced requests or `Route` otherwise.
   A `POST /v1/messages` goes through `RouteModel`, which wraps both and picks
   another member when the chosen one is out for the request's model family
   (issue #435).
3. The router returns **403 unknown selector** (fail closed, no upstream
   round-trip), **503 + Retry-After** (whole pool exhausted — wait until
   the soonest member resets; 503 not 429 so Claude Code retries and
   auto-resumes rather than ending the turn, issue #203), or the selected
   backend stored on the request context. With concurrency 1, worker routes
  use the same global sticky, failover, and preempt behavior as
  ordinary requests and store no assignment. Above 1, workers are assigned
  round-robin within the first N available members in effective order; a
  worker is reassigned on its next request when its member is unavailable or
  outside that window.
4. `proxy.New`'s director reads the resolved backend, picks the auth
   scheme by credential prefix (`sk-ant-oat*`→`Bearer`+`oauth-2025-04-20`
   beta; `sk-ant-api*`→`x-api-key`; else `Bearer` no beta), and forwards
   with response buffering disabled so SSE streams as it arrives. It joins
   root and `/v1`-suffixed upstream paths generically, including
   `/responses` and `/v1/responses`. **Full method+path passthrough** — the
   selector/auth boundary gates, not a route table; `/` is the catch-all,
   `/_gateway/*` mounts directly with no selector. Request and response
   bodies remain opaque: no schema inspection or translation. Two
   exceptions: the event type (and a failure's error code) at the head of a
   `chatgpt.com` `/responses` SSE stream, peeked before headers are sent
   (issue #345, step 6); and the top-level `model` of a `POST /v1/messages`
   JSON body of up to 128 MiB (`maxInspectedBody`), read only when the pool has
   an enabled native Anthropic member and replayed byte for byte
   (issue #435, `internal/backend/model.go`).
5. Response observer calls `quota.Extract` (headers only) and **merges**
   the snapshot under the backend's `QuotaKey()` — but only if it carries
   a quota window. `mergeSnapshot` (`internal/quota/quota.go`)
   carries absent fields forward, so a response reporting only the windows
   it touched never blanks resets it taught us last time (issue #163).
   `hasQuotaWindow` is the **write** gate — `cmd/agent-quota-gateway/main.go`
   drops an empty snapshot before it ever reaches the store (issue #121's
   admission guard). `HasData()` is the **read** gate, used on `Store.Get`
   for a missing key — that returns a stamped-but-empty snapshot, never an
   admitted one.
6. `pools.ModifyResponse` dispatches per-pool response handling: upstream
   **429** → synthetic **503** for a member switch, a precise pool-dry wait,
   or a same-member transient throttle depending on the classifier. A
   model-scoped Anthropic 429 parks the member for that model family only, and
   is forwarded as is when no member can serve the family
   (`internal/auto/model_scope.go`); native
   Anthropic **529** overload → synthetic same-member **503** with
   `Retry-After: 60`; **401/403** → park the dead credential and fail over (a
   revoked account never 429s, so without this the pool would stick to it);
   a ChatGPT-Codex 2xx stream whose first decisive event is `response.failed`
   + `server_is_overloaded` → synthetic same-member **503** with
   `Retry-After: 30` (`internal/auto/codex_overload.go`). The 529 and Codex
   overload paths do not change pool state.

### Packages

- `cmd/agent-quota-gateway/` — entrypoint, HTTP mux wiring, `/_gateway/*`
  handlers, embedded UI (`ui/index.html` via `//go:embed`), integration
  tests. `main.go` also runs the snapshot-key migration (pre-#115
  `<pool>/<nick>` → `<nick>`).
- `internal/backend/` — pool registry, env/JSON spec decoding, the
  resolver middleware, `QuotaKey()`/`NormalizeName`. `PoolRouter` lives
  here so `backend` does not import `auto` (which depends on it).
- `internal/auto/` — the routing brain. One in-memory `Controller` per
  pool (`auto.go`); `Pools` bundles them and implements `PoolRouter`.
  Sticky-reactive-zero-probe routing over a declared order or the sorted nick
  default, runtime
  mutations that write through to the config file (add/remove/move/disable
  members, priority, create pool — via a copy-on-write registry swap +
  `Controller.reconcileLocked`, issue #198), pool status views, and the
  preemptor (`preempt.go`) that returns the route to a higher-ranked member
  on the existing reset-driven cadence. Undeclared pools use sorted nick order
  for startup, failover, worker windows, and preempt-back; this replaces the
  former random-start/round-robin failover behavior.
- `internal/proxy/` — thin `httputil.ReverseProxy` wrapper; director
  stamps credential + upstream from the context.
- `internal/quota/` — Anthropic unified rate-limit header extraction +
  latest-snapshot-per-key `Store` (no history).
- `internal/poller/` — background poller for providers that emit no
  rate-limit headers (Z.ai/ZhipuAI, MiniMaxi, Volcengine Ark); polls only
  each pool's sticky member and the members live workers are assigned to,
  writes into the same store.
- `internal/config/`, `internal/configfile/` — env loading/validation and
  JSON file loading + precedence.
- `internal/persist/` — single debounced atomic state file (0600,
  temp+rename) for **runtime observation only**: sticky pointers, worker
  affinities and allocation cursors, exhausted maps, snapshots, and
  local-snapshot nicks. Operator intent
  lives in the config file (issue #198), not here. `internal/configfile/`
  owns the config write path (`Marshal` + debounced `Writer`).
- `internal/logging/` — one JSON line/request to stderr; bodies and
  credential headers never logged (V1 hard constraint — the proxy is the
  credential boundary). `internal/reqlog/` — opt-in debug dump.

### Key invariants (read multiple files before changing these)

- **Selector = pool name, never a credential.** It replaces the real
  token on the outbound request and is never forwarded, logged, or
  echoed — a client that mis-puts a real token in `ANTHROPIC_AUTH_TOKEN`
  does not leak it through a 403.
- **`QuotaKey()` is the nick alone, not `pool/nick`.** One account
  shared across multiple pools has a single exhaustion record read by
  every pool that selects it. Deliberate (PR #115) — it kills
  cross-pool staleness where one pool's "fresh-looking" copy gets picked
  after another exhausted it.
- **nick ↔ credential is a 1:1 bijection**, enforced at load. The same
  nick may appear in multiple pools (the intended way to share a
  subscription); a different credential for the same nick, or the same
  credential under a different nick, is a load error naming both.
- **Sticky until 429 or window-blocking.** A member is ridden until it
  returns 429 or its quota window reads blocking. For Anthropic backends
  a window must carry status `rejected` to block (utilization `1.0` +
  `allowed_warning` is the soft-cap/overage zone and still served, to
  preserve the prompt cache); for poller-tracked backends (no status)
  utilization `1.0` is the signal. The gateway never pre-empts a member
  the upstream still serves, and never probes to measure one.
- **A model-scoped limit never takes a seat out (issue #435).** The family
  park lives in the shared store (`Snapshot.ModelParks`, keyed by
  `QuotaKey()`), apart from the exhausted maps. It never moves the sticky
  pointer or a worker's affinity. `handleModelScoped429` must run before the
  stored snapshot is consulted: an older 5h rejection there would turn it into a
  whole-seat park until the scoped reset. The family name comes from the
  client's body, so it is stored and shown but never logged.
- **The config file is the single source of operator intent (issue #198).**
  A runtime change (add/remove/update/disable member, priority, create pool,
  move) builds a fresh validated `*backend.Registry` via copy-on-write
  (`Registry.With*` → `BuildFromSpec`, so the nick↔credential bijection is
  enforced on every mutation), swaps it in under `Pools.mu`, reconciles the
  affected controllers (`reconcileLocked` preserves healthy worker affinities
  with sticky/exhausted/local-snapshot observation), and flushes to
  `aqg.json`. No state-file overlay is used. On first deploy with no
  `aqg.json`, env + the legacy state overlay are merged once (state-wins) to
  bootstrap the file; env is never read again. `Registry` is
  immutable-after-build; the hot read path
  stays lock-free.
- **One process writes `aqg.json` and the state file, also across a SIGHUP
  handoff (issue #431, `cmd/agent-quota-gateway/handoff.go`).** The old process
  stops both writers before it starts the new one, and restarts them only if the
  handoff fails. Until the old one commits, the new one neither accepts a
  connection nor writes: it loads the config without the first-deploy bootstrap
  or the legacy migration. A new startup step that writes either file belongs
  after `takeOver` in `run`.
- **Trust boundary = loopback** (or the deployment's network ACL/firewall
  in shared mode, e.g. a Tailscale ACL or OpenVPN overlay). No auth on
  `/_gateway/*`, but browser cross-origin writes get 403 (issue #405); the
  bind address is validated at config load (loopback, or a literal
  non-loopback, non-wildcard IP for shared mode).

### Admin API

`GET /_gateway/health`, `/_gateway/quota?backend=<pool>` (active member's
snapshot), `/_gateway/pool[?pool=<name>]` (per-member health),
`/_gateway/activity` (rolling 60-min per-endpoint volume/error-rate/latency,
in-memory, `internal/activity`), `/_gateway/config` (effective config,
credentials redacted), `/_gateway/ui`,
plus runtime mutations under `POST|DELETE /_gateway/pool/{name}/...`
(priority, member add/remove/move, disable/enable, reprobe) and
`POST /_gateway/clear` (drop live-429 parks). Non-GET probes on the
read endpoints return 405 with an `Allow` header. See README "Runtime pool
configuration" for the full table.

## Conventions

- Conventional commits with package scope (`feat(auto):`, `fix(proxy):`,
  `ci:`, `docs:`) — consistent across history.
- Comments document the *why* at length — issue numbers, design tradeoffs,
  the exact failure mode a guard prevents. Match that density when
  touching load-bearing invariants; the long comment is usually the spec.
