# agent-quota-gateway

A credential-holding gateway for fleets of coding-agent workers: each worker addresses a pool by name, and the gateway spreads workers across subscriptions and rotates accounts as quotas run out.

## Who it's for

Operators who run many concurrent, autonomously driven coding-agent workers—Claude Code, Codex, and similar—on one or more machines, across several subscriptions or API keys, without giving any worker a real token.
Interactive TUI sessions and non-interactive workers are both in scope; a single person routing a few interactive agents is supported, but it is not the main use case.

## Why use it

- **Agent fleets first:** Per-worker affinity and spreading via `/_aqg/w/<worker-nickname>` ([per-worker affinity](#per-worker-affinity)).
- **Credentials stay at the gateway:** Clients send a pool name; the gateway swaps in the credential and never logs credentials or bodies ([security model](#security-model)).
- **Sticky quota-aware routing:** A worker stays on one account until a real `429` or blocking quota window, then fails over in declared or sorted order; a request-level `401`/`403` parks a member only after an independent gateway-owned probe confirms the credential is rejected ([pools and selectors](#pools-and-selectors)).
- **Wait and resume when a pool is empty:** An exhausted pool returns `503` with `Retry-After` up to the soonest reset, so Claude Code can wait and resume instead of ending the turn ([429/529 handling](#what-the-client-sees-on-an-upstream-429-native-anthropic-529-or-codex-capacity-overload)).
- **Opaque provider passthrough:** Anthropic Messages and OpenAI-compatible Responses pass through without translation, so new endpoints and beta headers work without gateway changes ([scope](#scope)).
- **Quota and health at a glance:** `/_gateway/quota`, `/_gateway/pool`, `/_gateway/ui`, and Z.ai / MiniMaxi / Volcengine Ark pollers expose the current view ([reading a pool's quota](#reading-a-pools-quota), [inspecting pool health](#inspecting-pool-health), [proprietary quota polling](#proprietary-quota-polling)).
- **Small deployment footprint:** One stdlib-only Go binary, a systemd deploy script, and optional shared mode over Tailscale/OpenVPN ([deploying as a systemd service](#deploying-as-a-systemd-service), [shared mode](#shared-mode-over-tailscale)).

## Not for

- Protocol translation between providers.
- Usage metering or billing history.
- A desktop multi-agent switcher for one person.

**License:** Source-available under [BSL 1.1](#license).

## Quickstart

```bash
git clone https://github.com/SHUKE-LABS/agent-quota-gateway && cd agent-quota-gateway
go build -o agent-quota-gateway ./cmd/agent-quota-gateway

# Declare a pool "auto" with two subscription accounts. The upstream
# defaults to api.anthropic.com, so no BASE_URL line is needed here.
AQG_POOL_AUTO_BACKEND_A=sk-ant-oat... \
AQG_POOL_AUTO_BACKEND_B=sk-ant-oat... \
  ./agent-quota-gateway
```

The gateway listens on `127.0.0.1:8080` by default. Point Claude Code at
it and choose a pool by putting its name in `ANTHROPIC_AUTH_TOKEN`:

```bash
ANTHROPIC_BASE_URL=http://127.0.0.1:8080 \
ANTHROPIC_AUTH_TOKEN=auto \
claude
```

The gateway joins request paths without inspecting their payloads. It
normalizes the leading `/v1` where needed, so a client base URL works either
way: set it to the gateway root
(`http://127.0.0.1:8080`, what Claude Code uses) **or** with a `/v1`
suffix (`http://127.0.0.1:8080/v1`, what OpenCode / Codex and SDKs that
hardcode `baseURL/v1` require). Both reach the upstream's `/v1` surface
correctly. A pool whose upstream base URL already ends in `/v1` likewise
accepts both `/responses` and `/v1/responses` without duplicating the version
segment.

The pool name replaces what used to be a real token — the consumer side
changes only its *value*, not its wiring. Pool and member names are
normalized: `AQG_POOL_AUTO_BACKEND_A` declares pool `auto`, member `a`
(lowercase, `_`→`-`), and the client selects it by sending `auto` in any
case.

### Per-worker affinity

Clients that need independent routing within one pool can put their existing
stable worker nickname in the reserved URL namespace:

```bash
ANTHROPIC_BASE_URL=http://127.0.0.1:8080/_aqg/w/agent-a \
ANTHROPIC_AUTH_TOKEN=auto \
claude
```

The selector still names the AQG pool through `Authorization` (or the
existing `X-Api-Key` fallback). A **worker nickname** is the routing identity
from the URL, including the worker nick used by mat. A **member nick** names a
subscription/account and is the shared quota key across pools. These are
separate identities; neither is a credential or authentication mechanism.
The namespace is removed before proxying, so the
upstream receives the same API path and query it would receive without the
namespace. No worker field is added to `backends.json`.

Each pool's `concurrency` setting controls worker routing (default `1`). At
`1`, a namespaced request uses the same global sticky, failover, and
preempt behavior as an ordinary request, while the gateway records the last
member it resolved to for the live pool view. A pool-dry request records that
the worker is alive but leaves its previous display attribution unchanged; a
worker that has only received pool-dry responses is not listed.
At values above `1`, the first N available members in effective order form the
worker window: declared `PRIORITY` order when present, otherwise sorted member
nick order. New workers are assigned to a least-used member, with ties broken
by the round-robin cursor. An assignment stays put while its member remains
available and inside the window unless that member has at least two more
workers than the least-used window member; then it is rebalanced on that
worker's next request. If a member becomes unavailable or falls outside the
window, the worker is reassigned on its next request. When a higher member
recovers, only workers needed to balance the window move back. A transient
same-member throttle, 529, or Codex capacity overload keeps the member
available and does not move its workers.

A real upstream quota rejection or confirmed credential failure makes the member
unavailable in every pool that shares the nick; each mapped worker is
reassigned within its pool window on its next request.

The dashboard shows each pool's concurrency in its header and lets you edit
it when the pool has at least two members. At concurrency `1`, the members
table shows the live workers column when any worker has a resolved member;
workers on a member whose status is not `serving` are shown as pending until
their next request. When concurrency is above `1`, the members table shows
worker counts and marks the current window; workers still recorded on a member
outside that window are shown as pending reassignment.

Worker assignments and the next first-use cursor are runtime routing
observations in the configured state file; the concurrency-`1` display
attribution is in-memory only. A worker observation expires after
one hour without a namespaced request in both concurrency modes; above `1`,
the expired affinity is removed from balancing and state, while at `1` the
display attribution disappears. Last-seen times are not persisted. At
concurrency above `1`, affinities loaded from state receive a fresh one-hour
window, a stale assignment is checked against the current window and
reassigned on that worker's next request. At concurrency `1`, any saved worker
assignments and cursor are discarded on load and reconcile. Without
`/_aqg/w/<worker-nickname>`, requests keep the existing global-sticky
behavior. At concurrency above `1`, the quota poller also reads every enabled
member a live worker is assigned to, so once a poll has seen that member at its
quota wall, the worker fails over after the next upstream rejection. In shared
mode, the existing listener and network ACL remain the trust boundary: callers
must not treat the worker nickname as authentication.

A **member name (nick) is the global identity for a physical account.** The
gateway keys quota state by `QuotaKey()` (see `internal/backend`), and
`QuotaKey()` is the nick alone — not `pool/nick`. This is deliberate: a
high-volume subscription added to several pools has its exhaustion recorded
once under that nick and read by every pool that selects it, so the same
account can be shared across pools without the cross-pool staleness where one
pool's "fresh-looking" copy gets picked after the other has already exhausted
it.

A park the quota store cannot represent follows the same rule (issue #254). A
confirmed `401`/`403` credential rejection, or a `429` with no usable reset, is a fact
about the credential itself — no quota-window field can carry it, so no
sibling pool could ever re-derive it from the shared store the way a
window-backed park is derived. The gateway copies that park directly into
every pool holding the nick the moment one pool observes it, so a revoked or
expired account stops being selected everywhere at once rather than being
discovered separately, pool by pool, on each one's own next `401`. A pool that
gains the nick later, because the member is added or moved there or the pool is
created with it, takes over the park with it (issue #409). Clearing it
— via `POST /_gateway/clear` or the per-nick clear — is symmetric: releasing
it from any one pool releases it everywhere it was propagated (see
[Clearing recorded parks](#clearing-recorded-parks)).

Two corollaries keep that sharing honest:

- **The same nick may appear in multiple pools** to share a single
  subscription. It is the intended way to add the same account to a second
  routing context.
- **The nick↔credential mapping is one-to-one.** A credential is bound to
  exactly one nick, and every declaration of a nick must use the identical
  credential. A different credential for the same nick (or the same
  credential under a different nick) is a load error that names both
  occurrences. Without this bijection, two quota keys would still alias one
  physical account.

The runtime add-member API (see [Runtime pool configuration](#runtime-pool-configuration))
is unaffected — it resolves a known subscription's credential and base URL
across pools and keeps its own same-nick-slot overwrite/conflict rules.

For an OpenAI-compatible Responses client, use a separate selector and pool:

```bash
AQG_POOL_RESPONSES_BASE_URL=https://openai-compatible.example/api/v1 \
AQG_POOL_RESPONSES_BACKEND_RESPONSES_KEY=openai-compatible-token \
OPENAI_BASE_URL=http://127.0.0.1:8080 \
OPENAI_API_KEY=responses \
your-client
```

The pool name (`responses` here) is the only application-class boundary.
Keep Anthropic members in Anthropic-facing pools and Responses members in
Responses-facing pools; AQG treats both payloads as opaque HTTP/SSE data.

### Auth schemes

The gateway picks the outbound auth scheme per credential, by prefix:

| Credential prefix | Sent upstream as | For |
|-------------------|------------------|-----|
| `sk-ant-oat…`     | `Authorization: Bearer` + `oauth-2025-04-20` beta | native Claude subscription / OAuth (also compatible vendors reselling real Anthropic OAuth tokens) |
| `sk-ant-api…`     | `x-api-key` | Anthropic pay-as-you-go API key |
| anything else     | `Authorization: Bearer` (no beta) | non-native Claude-compatible vendor key |

Metering quota on subscription (`sk-ant-oat…`) tokens is the primary use —
those carry the depletable 5h/7d limits worth watching. API keys and
non-native vendors generally do not report quota headers (see
[Quota snapshots](#quota-snapshots)).

Loopback-only reverse proxy for opaque HTTP/SSE APIs, sized for local
Anthropic Messages and OpenAI-compatible Responses workflows.

## What it is

A single-binary Go server that listens on `127.0.0.1` and forwards any
method and path to the selected upstream (Anthropic clients use
`/v1/messages`; OpenAI-compatible clients use `/responses` or
`/v1/responses`), preserving streaming and headers. Request and response
payloads are opaque to the gateway: it performs no body inspection,
translation, or provider detection, with two exceptions:

- The event type (and a failure's error code) at the head of a ChatGPT-Codex
  `/responses` stream, peeked before any header is sent to absorb an in-stream
  capacity failure (issue #345).
- The top-level `model` of a `POST /v1/messages` JSON body of up to 128 MiB, in
  a pool with an enabled native Anthropic member. It routes around a
  [model-scoped limit](#model-scoped-limits) (issue #435). The body still goes
  upstream byte for byte.

For multiple machines that share one set of pool credentials, an opt-in
[shared mode](#shared-mode-over-tailscale) binds a non-loopback overlay/IP
address (Tailscale, an OpenVPN overlay, or any address a fleet's own
network trusts) so they ride one authoritative instance.

The gateway owns one or more named **pools**. A pool is a set of
*interchangeable* backends — one client-facing application contract and the
same quota semantics — each holding a real upstream credential. A client
never sends a real token: it
sends a **pool name** (via `ANTHROPIC_AUTH_TOKEN`, which Claude Code puts
on the `Authorization` header), and the gateway picks a backend from that
pool and swaps in its credential before forwarding. The gateway
auto-rotates within the pool, switching members on a real `429` so one
local user can ride several authorized accounts from a single endpoint
without any client ever seeing a credential.

Everything is a pool. There is no non-pool mode: even a single account is
declared inside a pool. The client-facing pool selector is the application
boundary: Anthropic Messages clients and OpenAI-compatible Responses clients
must use different pool names, and operators must not place members from
different application/protocol classes in one pool. AQG does not infer that
contract from nick, token prefix, hostname, or request body.

## Scope

- Opaque HTTP/SSE passthrough for Anthropic Messages and OpenAI-compatible
  Responses. AQG does not translate or validate provider-specific schemas;
  any additional protocol support is an upstream/client contract.
- Full method + path passthrough. Any method on any path is forwarded to
  the upstream — the upstream is the authority on what it serves, so new
  or compatible-API endpoints (e.g. `GET /v1/models`, batch polling, the
  Files API) pass through instead of hitting a gateway 404 or 405. What
  gates a request is the selector/auth boundary, not its method: an
  unknown or missing selector still fails closed with `403` for every
  method.
- Streaming (SSE) is forwarded without buffering — the first event
  reaches the client as soon as the upstream writes it, even if the
  request is still uploading.
- Error responses from upstream propagate to the client with the original
  status code, except those response paths handle specially: a `429` (quota),
  and a request-level `401`/`403`, which first gets an independent,
  gateway-owned credential probe. A probe returning `401`/`403` (only `401` for
  Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark) confirms the
  backend credential was rejected (revoked, expired, or pulled), so the pool
  fails over to a healthy member rather than sticking to a dead account. An
  accepted or inconclusive probe keeps the member serving and returns the
  original status with a credential-free diagnostic telling the client to
  check its base URL or endpoint. If every enabled member is parked only for
  confirmed `401`/`403`, later client requests retry the first parked member
  in effective order; concurrent requests may all reach that upstream. A recovered
  credential is released by its next non-`401`/`403` response. A native
  Anthropic `529` overload becomes a same-member `503` with `Retry-After: 60`;
  a ChatGPT-Codex stream that fails with `server_is_overloaded` before any
  output becomes a same-member `503` with `Retry-After: 30`.
  See [Pools and selectors](#pools-and-selectors).
- One log line per request (method, path, status, duration, request ID).
  If the response breaks off partway, the line also carries `aborted`:
  `"client"` when the client disconnected, otherwise `"upstream"`. `status`
  is then still the code that was sent, usually `200`.
  Request bodies, response bodies, and credential headers are never
  logged.
- Pool-based routing. The inbound `ANTHROPIC_AUTH_TOKEN` is a local pool
  name, never forwarded upstream. Unknown or missing selectors fail
  closed with `403` — there is no silent fallback.
- Quota snapshots are captured from upstream rate-limit headers and
  exposed at `GET /_gateway/quota`, keyed per account. Header-derived
  freshness usually follows real client traffic. After a stored weekly
  reset, a `chatgpt.com` Codex member gets one fixed background hello to
  start its next session; it does not inspect client bodies or affect
  routing. Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark use the background
  poller for their proprietary quota endpoints (see
  [Proprietary quota polling](#proprietary-quota-polling)).

Out of scope:

- Protocol detection, request/response body inspection beyond the two
  exceptions in [What it is](#what-it-is), and protocol translation.
- Quota-watermark or concurrency-aware load spreading. A pool fails off a
  member on a real `429`, or once the quota store reports its window
  **blocking** — a `rejected` status for an Anthropic backend, or (for a
  poller-tracked backend, which reports no status) utilization `1.0`; see
  [Proprietary quota polling](#proprietary-quota-polling). It never pre-empts
  a member the upstream still serves (an Anthropic window at `1.0` with
  `allowed_warning` keeps serving, to maximize prompt-cache retention) and
  never spreads concurrent requests across accounts.
- **Cross-pool fallback / manual pool switching** — e.g. "all
  subscription pools are exhausted, borrow the `api` pool for 30 minutes".
  Pools are independent here; choosing between them is the client's job
  (it picks the pool name). A scheduler that moves traffic between pools
  is deliberately not built yet.
- TLS termination (front it with a reverse proxy or `stunnel` if needed).
- Request/response body modification, caching, retries.
- Quota history or per-request metering — only the latest snapshot per
  backend is kept. Snapshots are merged field-by-field, so a window absent
  from one response/poll no longer clears a reset already learned.
- Authentication on `/_gateway/*` — loopback is the trust boundary (in
  [shared mode](#shared-mode-over-tailscale) the deployment's own network
  ACL/firewall is, and the `/_gateway/quota` view becomes readable by
  every client that can reach the bound address).
- Docker image or other packaging — `go build` is the deliverable.

## Pools by kind

A pool groups accounts that are *interchangeable* — same models, same
quota behaviour — so auto-rotation can fail over between them freely. Keep
different kinds in different pools:

```bash
# Native subscriptions — the main pool.
AQG_POOL_AUTO_BACKEND_A=sk-ant-oat...
AQG_POOL_AUTO_BACKEND_B=sk-ant-oat...

# Anthropic API keys — their own pool (no observable quota; they fail when
# the prepaid balance runs out).
AQG_POOL_API_BACKEND_K=sk-ant-api...

# A non-native Claude-compatible vendor — needs its own upstream. A member
# may override the pool default (e.g. a regional mirror) with a |url tail.
AQG_POOL_Z_AI_BASE_URL=https://open.example/anthropic
AQG_POOL_Z_AI_BACKEND_X=vendor-key-x
AQG_POOL_Z_AI_BACKEND_Y=vendor-key-y|https://mirror.example/anthropic

# OpenAI-compatible Responses clients — a separate application pool.
AQG_POOL_RESPONSES_BASE_URL=https://openai-compatible.example/api/v1
AQG_POOL_RESPONSES_BACKEND_RESPONSES_KEY=openai-compatible-token

# A mixed pool with an explicit member order. Unlisted members follow in
# sorted nick order.
AQG_POOL_CHN_BACKEND_ZAI=zai-key
AQG_POOL_CHN_BACKEND_M3=m3-key
AQG_POOL_CHN_PRIORITY=zai,m3
```

Clients then select `auto`, `api`, `z-ai`, `responses`, or `chn`. Each pool
rotates independently; the gateway does not move traffic between pools on
its own. Do not put Anthropic-facing and Responses-facing members in the
same pool: pool selection is the client/operator contract, not an inferred
protocol classification.

### Ordered routing within a pool

Every nonempty pool uses one effective member order. With no declared
priority, members are ordered by member nick in sorted order. With
`AQG_POOL_<POOL>_PRIORITY=<nick>,<nick>,...`, the declared nicks come first
in that order, followed by every unlisted member in sorted nick order. The
declaration remains optional; an omitted or empty list means the sorted
default.

An ordinary request starts on the first available member in effective order
and stays sticky there until that member is unavailable. Failover selects the
highest-ranked available member. This applies to every pool and intentionally
changes undeclared pools from random startup and round-robin failover to
sorted startup and failover. The order is by member nick only — vendor and
model names do not affect routing.

At concurrency above one, the first N available members in the same effective
order form the worker window. New workers are assigned to a least-used member,
with ties following the round-robin cursor. Existing worker affinity stays put
while its member remains available inside the window unless its worker count
is at least two above the least-used member; rebalance happens on that worker's
next request. A member outside the current window is reserved for new worker
assignments, though an incumbent fallback may keep its sticky route until
reassessment.
Concurrency one uses the shared global sticky route for ordinary and
namespaced requests.

Preempt-back uses this same order, including the sorted default. When a
higher-ranked member recovers while a lower-ranked member is active, the
background preemptor returns the ordinary route on its existing reset-driven
cadence. Recovery waits for the latest eligible blocking quota-window reset
when a live failed-response park spans more than one window; a statusless full
snapshot can extend that existing park but can never create a store-only park.
Z.AI's monthly long window remains excluded from chat recovery. A quota reset
never releases a member parked for a rejected credential (`401`/`403`): the
preemptor passes over it until that park expires or is cleared. A reset within
the five-minute cadence is handled at its reset time; a farther reset is
rechecked at each cadence mark. Recovery does not force a synchronous switch
or add an upstream probe. A member that resets but is immediately rate-limited
again is not selected repeatedly; reactive `429` failover keeps precedence.
Worker affinities outside the window return on their own next request.

An explicit order can be set or cleared through
`POST /_gateway/pool/{name}/priority`; posting `[]` returns routing to sorted
nick order. Adding a member to a pool without an explicit declaration needs no
placement. The declaration can stay partial: unlisted members follow in
sorted order.

## Environment variables

There is deliberately no pool protocol field or `AQG_POOL_<POOL>_PROTOCOL`
variable. Use different client-facing pool names for different application
classes and configure each pool's `BASE_URL` and members accordingly.

| Variable | Default | Notes |
|----------|---------|-------|
| `AQG_POOL_<POOL>_BACKEND_<NICK>` | _(at least one required)_ | A pool member's credential, optionally `=<cred>\|<base-url>` to override the pool default upstream for that member. `<POOL>` and `<NICK>` are normalized (`AQG_POOL_Z_AI_BACKEND_KEY_A` → pool `z-ai`, member `key-a`). |
| `AQG_POOL_<POOL>_BASE_URL` | `ANTHROPIC_BASE_URL` | The pool's default upstream; scheme and host are required. Omit it for pools that hit `api.anthropic.com`. |
| `AQG_POOL_<POOL>_PRIORITY` | _(optional)_ | Comma-separated member nicks, highest ranked first (e.g. `zai,m3`). Unlisted members follow in sorted order; without a declaration all members use sorted nick order. Carries no credential. See [Ordered routing within a pool](#ordered-routing-within-a-pool). |
| `AQG_POOL_<POOL>_CONCURRENCY` | `1` | Number of available members that may serve namespaced workers. Values above 1 use the first N available members in effective order, assigning new workers to the least-used member and lazily rebalancing skewed assignments. |
| `ANTHROPIC_BASE_URL` | `https://api.anthropic.com` | Default upstream inherited by any pool without its own `BASE_URL`; scheme and host are required. |
| `LISTEN_ADDR` | `127.0.0.1:8080` | Loopback address only (`127.0.0.1`, `::1`, `localhost`); the build refuses anything else. Mutually exclusive with `SHARED_LISTEN_ADDR`. |
| `SHARED_LISTEN_ADDR` | _(unset)_ | Opt into [shared mode](#shared-mode-over-tailscale): bind a single non-loopback overlay/IP address (e.g. a Tailscale address, `100.64.0.0/10` / `fd7a:115c:a1e0::/48`; or any other overlay/LAN address the deployment trusts, such as an OpenVPN `10.8.0.0/24`) instead of loopback, so other machines that can reach it share one authoritative gateway. Must be an IP literal; loopback, `0.0.0.0`/`::`, and names are rejected at startup. Mutually exclusive with `LISTEN_ADDR`. |
| `SHARED_WRITE_ALLOW` | _(unset)_ | Comma list of IP literals or CIDRs (e.g. `100.64.1.2,fd7a:115c:a1e0::/48`) allowed to change gateway state. When set, any non-`GET`/`HEAD` request under `/_gateway` from a peer outside the list gets `403`; loopback is always allowed, and reads plus proxy paths are untouched. Unset leaves writes open to every reachable client. See [Restricting admin writes](#restricting-admin-writes). Names, a malformed entry, or a set-but-empty value (including `SHARED_WRITE_ALLOW=`) fail startup. Like `AQG_POOL_*`, a first-start bootstrap seed: once `aqg.json` exists, set `shared_write_allow` there instead. |
| `VOLC_ACCESSKEY` | _(unset)_ | Volcengine IAM Access Key ID. Required when any pool backend has a base URL containing `volces.com` — the background poller needs these account-level credentials to call `GetCodingPlanUsage`. Unrelated to the inference key stored in `AQG_POOL_*_BACKEND_*`. Deliberately env-only (issue #301): account-level signing credentials are not pool-member intent, so they stay out of `aqg.json`; a missing pair surfaces as the member's `last_err` in pool status. |
| `VOLC_SECRETKEY` | _(unset)_ | Volcengine IAM Secret Access Key. Required alongside `VOLC_ACCESSKEY` for Volcengine Ark quota polling. If either var is absent at poll time, the poll is skipped and the prior snapshot is preserved. Env-only by design — see `VOLC_ACCESSKEY`. |
| `HTTPS_PROXY`, `HTTP_PROXY`, `NO_PROXY` | _(unset)_ | Standard egress proxy settings (lowercase names work too), honoured by every upstream request: inference, quota polling and probes. `HTTPS_PROXY` applies to `https://` upstreams and `HTTP_PROXY` to `http://` ones; loopback upstreams are always reached directly. List any other upstream that must bypass the proxy, such as one on the LAN, in `NO_PROXY`. Never stored in `aqg.json`: they are read from the process environment on every start, so restart the gateway after a change. |
| `AQG_STATE_FILE` | see notes | Path for the persistent state file. When unset the gateway falls back to `$STATE_DIRECTORY/state.json` (set automatically by systemd when `StateDirectory=agent-quota-gateway` is in the unit — the default install already sets this). An empty resolved path disables persistence: all runtime state is in-memory only and lost on restart. When a config file declares an empty `state_file`, startup warns with the config path; set `state_file` in that file and restart. The file stores **runtime observation only** — sticky pointers, per-worker affinities and their first-use cursor, exhausted maps, quota snapshots, and per-pool local-snapshot nicks. **Operator intent (pools, members, credentials, priority, disabled) lives in the config file, not here** (issue #198). Writes are atomic (temp-file + rename) at mode 0600 and coalesced via a 200 ms debounce; a failed write is retried automatically, at most 60 s apart. A missing or unparseable file at startup is silently ignored and a fresh state begins. A pre-#198 state file may also contain legacy `config` / `added_pools` keys. First-deploy bootstrap reads the full overlay once; an existing-file start reconciles legacy `priority_override` and `disabled` (issues #241, #259) and **reports only** legacy `removed_members` / `added_members` (the credential-bearing keys are never silently applied), as described in [Config file](#config-file). When `aqg.json` declares an empty `state_file`, that migration may discover the old file through `AQG_STATE_FILE` or `$STATE_DIRECTORY` without enabling persistence or saving the discovered path. |
| `AQG_DEBUG_LOG_REQUESTS` | _(unset)_ | Set to `1` to dump every inbound request and outbound upstream request to stderr for debugging; any other value (or unset) leaves it off. Credentials are always redacted — the `Authorization` and `x-api-key` headers are never logged — but the inbound request body is dumped (truncated to 500 bytes) and may contain user message content, so enable only in dev/debug runs. This env var is a **first-start bootstrap seed** exactly like `AQG_POOL_*` (issue #301): read only in env-only mode and when generating a fresh `aqg.json`, whose `debug.log_requests` section then owns the setting. Once a config file exists it is never read again — flip logging on a running gateway via `POST /_gateway/debug` or the UI instead (no restart). |

Startup fails closed on: an empty credential, a `BASE_URL`
on a pool with no members, a malformed upstream URL, an unrecognized
`AQG_POOL_*` shape, two keys colliding on the same pool/member, a
`PRIORITY` that is empty, repeats a nick, names a nick that is not a member
of the pool, both `LISTEN_ADDR` and
`SHARED_LISTEN_ADDR` set at once, a `SHARED_LISTEN_ADDR` that is
loopback, the wildcard address, or not an IP literal, or a
`SHARED_WRITE_ALLOW` entry that is not an IP literal or CIDR. A `|` in a
credential is rejected because the tail must parse as a URL — tokens do
not contain `|`.

**No pools at all** is config-source-dependent (issue #298). In env-only
mode (below) it still fails startup — a pure env-only deployment with
nothing configured is a misconfiguration, not a deliberate empty state. With
`AQG_CONFIG` set, an empty `aqg.env` (first deploy, no `aqg.json` yet) or an
existing zero-pool `aqg.json` both boot instead: the service comes up,
`GET /_gateway/pool` returns empty, and a WARNING is logged naming
`POST /_gateway/pool` (or the UI) as the recovery path — a freshly-bootstrapped
file's warning also names re-seeding `AQG_POOL_*` env vars and restarting
before adding anything through the API, since env is read only once, the
very first time `aqg.json` is written, and never again after (issue #198).
If `AQG_POOL_*` vars are set while an existing zero-pool `aqg.json` is in use,
the warning names the ignored variables (never their values) and how to
[re-seed from them](#aqgenv-is-ignored) (issue #422).

In env-only mode (no config file resolved) pools live in the environment and
the gateway reads no credential from disk (see [Security model](#security-model)).
If you prefer a `.env`, source it before launch (`set -a; . ./.env; set +a`) or
use systemd `EnvironmentFile=` / a secret manager. Once a config file is in play
(the deployed default — see the next section), `aqg.json` is the source of truth
and the environment is only a first-start bootstrap seed.

## Config file

`aqg.json` is the **single source of truth for operator intent** (issue #198):
pools, members (credential + `base_url`), priority, and the `disabled`
flag. Every runtime mutation made through the UI/API — add/remove/update a
member, disable/enable, set priority, create a pool, move a member — is
**written through to `aqg.json`** (debounced atomic write at 0600). There is no
separate persisted overlay: the state file holds only runtime *observation*
(see the `AQG_STATE_FILE` note above).

**Config source resolution (highest to lowest):**

1. `--config <path>` flag
2. `AQG_CONFIG=<path>` environment variable
3. `./aqg.json` in the current working directory
4. Environment variables (env-only mode — see below)

**How env and the config file relate (the bootstrap-once contract):**

- If a config path resolves (1–3) **and the file exists**, the gateway reads it
  and **ignores `AQG_POOL_*` env entirely**. UI/API mutations round-trip back
  to that file.
- If a config path resolves **but the file does not exist yet** (first deploy),
  the gateway **bootstraps it once**: it merges the `AQG_POOL_*` env with any
  operator mutations recorded in the state file (`state`-wins precedence),
  writes `aqg.json` at 0600, and then reads only `aqg.json` on every subsequent
  start — **the environment is never consulted again**. This is how an existing
  env-based deploy upgrades: keep the `EnvironmentFile` in place for the first
  start, then edit pools in `aqg.json` (or via the UI).
- If **no config path resolves at all** (no flag, no `AQG_CONFIG`, no
  `./aqg.json`), the gateway runs in **env-only mode**: pools come from the
  environment, nothing is written to disk (zero credentials on disk — the local
  dev default), and UI mutations are in-memory only.

**Legacy state-file operator intent (issue #241):**

When the deploy pins `AQG_CONFIG` to a fixed path under the systemd
`StateDirectory`, `aqg.json` is never overwritten by a redeploy — so a
pre-existing `aqg.json` survives every upgrade. A legacy operator who adjusted
a pool's priority through the pre-#198 runtime API may still have that adjustment
recorded as `config.<pool>.priority_override` in the state file.

On every config-file start the gateway reconciles that legacy priority into
`aqg.json` before serving, then removes the consumed `priority_override` key
from the state file. The deletion is the migration lock: after it succeeds,
`aqg.json` is the sole source of priority intent and later UI changes are not
reverted on restart. A crash after the config write but before key deletion is
safe — the next start sees the same exact order, leaves `aqg.json` untouched,
and retries the deletion. A state-file deletion failure is logged but does not
prevent startup; cleanup is retried on the next start.

If `aqg.json` declares no `state_file`, this migration alone probes
`AQG_STATE_FILE` and then `$STATE_DIRECTORY/state.json` for a legacy overlay.
The discovered location is not written into `aqg.json` and does not re-enable
runtime persistence. A non-empty configured `state_file` is always used as-is;
the gateway never probes past it to a possibly stale file.

Legacy priority nicks are normalized, filtered to current pool members, and
deduplicated before migration. A priority with no surviving member fails
startup and names the state/config paths that need repair. A missing pool is
logged and skipped. Legacy `disabled` entries are
migrated the same way (issue #259): listed nicks that are configured and
currently enabled are disabled in `aqg.json`; non-member nicks are logged and
skipped; the key is consumed at the pool level once every listed nick has been
handled. A disabled member already disabled in `aqg.json` produces no rewrite
for that pool, but the key deletion is still attempted. `removed_members` and
`added_members` are **reported only** — both are credential-bearing and
asymmetric-recoverable (a stale removal can lose a credential the operator
still needs; a stale addition can re-inject a rotated credential), so the
gateway never applies them on the existing-file path; the startup log names
the state-file path, the pool and the nicks, and the first `persist.flush`
erases the key on its own schedule. The discover contract is unchanged: only
the first candidate with a decodable overlay wins, so a `priority_override` in
`$AQG_STATE_FILE` and `disabled` in `$STATE_DIRECTORY/state.json` are **not**
silently merged — both keys must live in the resolved overlay for both
migrations to apply. Hand-adding a legacy key after it has been consumed does
not create a supported live overlay; the supported intent-channel is
`aqg.json` and the UI/API.

A malformed file, an unknown JSON key, or a file with looser-than-0600
permissions causes startup to fail closed — no silent fallback to env.

**File format:**

```json
{
  "base_url": "https://api.anthropic.com",
  "listen_addr": "127.0.0.1:8080",
  "shared_listen_addr": "",
  "shared_write_allow": [],
  "state_file": "",
  "debug": { "log_requests": false },
  "pools": {
    "<POOL>": {
      "base_url": "<pool-default-upstream>",
      "members": {
        "<NICK>": {
          "credential": "<real-credential>",
          "base_url": "<optional-per-member-override>",
          "disabled": false
        }
      },
      "priority": ["nick-a", "nick-b"]
    }
  }
}
```

The file format has no protocol marker. Keep a pool such as `responses`
separate from Anthropic-facing pools and let each client select its matching
pool name.

**Env ↔ File mapping table:**

| Env var | JSON path | Notes |
|---------|-----------|-------|
| `AQG_POOL_<P>_BACKEND_<N>` | `pools.<P>.members.<N>.credential` | Required. |
| `AQG_POOL_<P>_BACKEND_<N>\|<URL>` | `pools.<P>.members.<N>.base_url` | Optional per-member override. |
| _(runtime disable via UI/API)_ | `pools.<P>.members.<N>.disabled` | `true` takes the member out of selection until re-enabled. Persisted to config (issue #198). |
| `AQG_POOL_<P>_BASE_URL` | `pools.<P>.base_url` | Pool-level default. |
| `AQG_POOL_<P>_PRIORITY` | `pools.<P>.priority` | Array of nicks, highest first. |
| `AQG_POOL_<P>_CONCURRENCY` | `pools.<P>.concurrency` | Omit for the default (`1`). Must be an integer >= 1; values above 1 use a moving window of available members. |
| `ANTHROPIC_BASE_URL` | `base_url` | Gateway default upstream. |
| `LISTEN_ADDR` | `listen_addr` | Loopback-only bind address. |
| `SHARED_LISTEN_ADDR` | `shared_listen_addr` | Overlay/IP bind address for shared mode (e.g. Tailscale). |
| `SHARED_WRITE_ALLOW` | `shared_write_allow` | Array of IP literals / CIDRs allowed to send `/_gateway` writes (issue #349). Omit the key for no restriction. |
| `AQG_STATE_FILE` | `state_file` | Path to persistent state file. |
| `AQG_DEBUG_LOG_REQUESTS` | `debug.log_requests` | Request dump toggle (issue #301). Env seeds the first bootstrap only; afterwards the JSON key is the source of truth and `POST /_gateway/debug` flips it live. The section is written only when on — an absent `debug` key and `false` mean the same thing. |

**Sample file:**

A `aqg.sample.json` file is provided in the repository. Copy it to `aqg.json`,
fill in real credentials, and set permissions:

```bash
cp aqg.sample.json aqg.json
chmod 600 aqg.json   # required: gateway rejects looser permissions
# Edit aqg.json with your real credentials
./agent-quota-gateway   # or: --config aqg.json
```

The sample file contains placeholder credentials (`*-PLACEHOLDER-*`);
replace them with your real credentials. The repository gitignores `aqg.json`
so your real file is never committed by default.

## Smoke test

With the gateway running and a pool declared as
`AQG_POOL_AUTO_BACKEND_A=…`, select it with a bearer token equal to the
pool name:

```bash
curl -N -X POST http://127.0.0.1:8080/v1/messages \
  -H 'Content-Type: application/json' \
  -H 'anthropic-version: 2023-06-01' \
  -H 'Authorization: Bearer auto' \
  -d '{"model":"claude-haiku-4-5-20251001","max_tokens":16,"messages":[{"role":"user","content":"say hi"}]}'
```

You should see streaming SSE events back. The `-N` flag is required so
`curl` does not buffer the response itself. An unknown or missing selector
returns `403 {"error":"unknown backend selector"}` without any upstream
round-trip.

When the gateway answers a request itself (this `403`, the pool-dry `503`, or
the `400` for an invalid worker namespace), it first reads and discards the
request body, so a client that is still uploading gets the status instead of a
broken pipe. It stops after 128 MiB or 20 seconds and answers anyway.

An OpenAI-compatible client uses its separate pool selector (for example,
`responses`) and may call either `/responses` or `/v1/responses`; the gateway
forwards the opaque JSON or SSE exchange to that pool's configured upstream.

## Pools and selectors

A client sends a pool name and the gateway auto-rotates within it. The
consumer never needs to know pool membership — it sends `auto` (or any
pool name) and the gateway routes to one member, switching accounts on its
behalf when one runs out. Routing is **sticky and reactive**; the background
Codex weekly hello below is independent of member selection:

- **Sticky.** Every request to a pool reuses the same member so Anthropic's
  per-account prompt cache keeps paying off. The gateway does not compare
  using quota consumption.
- **Reactive switch, no watermark below full.** A member remains active while
  requests succeed. What blocks it depends on the snapshot: for an Anthropic backend, whose headers
  carry a per-window status, only a `rejected` status blocks — a window at
  utilization `1.0` with status `allowed_warning` is in the soft-cap / overage
  zone and **still served**, so the gateway keeps using it rather than wrongly
  parking it (and, with every member at `1.0`-but-allowed, reporting the whole
  pool exhausted). For a poller-tracked backend (Z.ai / MiniMaxi / Ark), whose
  dashboard API reports only a utilization fraction and no status, a fresh
  `1.0` cap must be paired with a failed upstream response; the snapshot alone
  keeps the member eligible. For a ChatGPT-Codex member
  (`chatgpt.com` backend), whose `429` carries the `x-codex-*` metered family
  instead of Anthropic headers, a failed metered 429 with a window at the cap
  parks it, using a future reset or the bounded fallback when needed (issues
  #304, #314 — the `usage_limit_reached` marker alone throttles the same
  member instead of parking it). Separately, any original upstream non-2xx
  response can park it when a fresh eligible statusless window is full; the
  snapshot alone keeps the member eligible.
- **Dead-credential switch.** A member is parked for the conservative default
  window only when its request-level `401`/`403` is confirmed by an independent
  gateway-owned probe; the pool then fails over. The probe is one minimal model
  call with the member's own credential: the Codex hello for ChatGPT-Codex, a
  `max_tokens: 1` Messages call for every other provider. For Z.ai / ZhipuAI,
  MiniMaxi, and Volcengine Ark only a `401` confirms the rejection; a `403` is
  inconclusive, because a healthy account may refuse the probe's Claude model
  name. Their quota endpoints are not used: they do not report a dead key in the
  HTTP status (issue #406). A dead account never emits a
  `429`, so without this the pool would stick to it and return the auth error
  to every client. If the same nick is a member of other pools,
  the park is copied into every one of them immediately (issue #254), and into
  any pool that gains the nick while the park lasts (issue #409) — the
  credential is equally dead there, and no sibling pool would otherwise learn
  that fact until its own next `401`. The park is cleared, everywhere it was
  copied to, by `POST /_gateway/clear` once the account is restored, or
  retried automatically when the window elapses. If all enabled members are
  unavailable only because of these auth-rejection parks, the next real
  client request is forwarded to the first parked member in effective order.
  A repeated `401`/`403` is returned with `Retry-After`; any other upstream
  status releases that auth park across sibling pools before normal response
  handling (so a `429` still applies its quota park). Concurrent client
  requests can all reach the parked member. Accepted or inconclusive probes
  leave the member in rotation and return the original status with a short
  JSON diagnostic; verdicts are coalesced per credential and cooled down for
  60 seconds. Quota parks, including fallback parks, continue to produce the pool's
  synthetic `503` with the quota `Retry-After`.
- **No quota-routing probe.** The starting member is the first available one in
  effective order (or a valid persisted sticky member), and the gateway never
  contacts a member just to measure quota. A request-level auth failure may
  cause the separate status-only credential check described above. The Codex hello starts the upstream weekly
  session after its stored reset; its quota headers update the shared
  snapshot, but it never moves the sticky pointer or changes exhaustion
  state. Rolling 5-hour windows remain anchored to real use.

See [Ordered routing within a pool](#ordered-routing-within-a-pool) for the
sorted default, explicit priority declarations, and recovery timing.

### What the client sees on an upstream 429, native Anthropic 529, or Codex capacity overload

On a `429` from the current member the gateway does **not** forward the
`429`, except when [no member can serve the requested
model](#model-scoped-limits). Anthropic's `429` is a pre-stream rejection, so
the gateway handles it on the response side and never resends a request; the
*client* replays its own body. A native Anthropic `529` capacity overload
follows a separate same-member path. The `503` flavours the gateway can emit, each with its
own body and `Retry-After`, are summarised below — bodies are deliberately
distinct where the response paths take different actions (issue #245).

| Flavour | Body | `Retry-After` | Lands on |
|---|---|---|---|
| **Switch** — a member is still available, the sticky pointer has already advanced | `{"error":"backend switching; retry"}` | `1` (fixed) | another member |
| **Pool dry** — every member is exhausted; the sticky pointer is pre-pointed at the soonest-resetting member | `{"error":"all backends rate-limited"}` | precise wait until the soonest member resets (or a conservative 5-hour window) | the soonest-resetting member |
| **Z.ai/Zhipu throttle absorbed** (issue #153 / #316 / #249) — proxy `429` is a transient `1302` concurrency throttle when no fresh full eligible window is present and the pool's poller is not stale | `{"error":"backend throttled; same member"}` | `3` (fixed; longer than the switch hint so a single-member z.ai pool's retry lets the concurrency window free up) | the same member |
| **Anthropic per-minute rate-limit back-off** (issue #191) — transient RPM/ITPM/OTPM throttle, clears in seconds | `{"error":"backend throttled; same member"}` | upstream `retry-after` clamped to `[1, 3]` s, defaulting to `3` | the same member |
| **Model-scoped switch** (issue #435) — the member is out for the requested model only, and another member can serve it; the sticky pointer does not move | `{"error":"backend switching; retry"}` | `1` (fixed) | another member, for that model only |
| **Native Anthropic overload** (issue #258) — upstream `529` capacity wobble, not quota exhaustion | `{"error":"backend throttled; same member"}` | `60` (fixed) | the same member |
| **Codex capacity overload** (issue #345) — `chatgpt.com` answers `200` and the stream fails with `server_is_overloaded` ("Selected model is at capacity") before any output | `{"error":"backend throttled; same member"}` | `30` (fixed) | the same member |

The **native Anthropic overload** flavour is selected by the upstream status and
the backend's native `api.anthropic.com` host identity, not by reading the
streaming response body. It leaves the active member and all exhaustion state
unchanged, strips upstream rate-limit headers, and hides Anthropic's overload
text behind the synthetic same-member body. The 60-second wait is long enough
to let a capacity wobble clear while remaining a transient retry signal.

The **Codex capacity overload** flavour exists because ChatGPT reports an
at-capacity model inside a `200` SSE stream, where no status classifier can
see it, and Codex ends the turn on that in-stream failure while it retries an
HTTP `503` after `Retry-After`. For a `chatgpt.com` member's `POST
…/responses` answered `2xx`, `text/event-stream`, and not content-encoded, the
gateway holds back the stream prefix until the first event that is not
`response.created`, `response.in_progress`, `response.queued`, or
`response.metadata` (comments are skipped; the type is read from the `data`
JSON, as Codex reads it). If that event is `response.failed` with
`error.code` `server_is_overloaded`, the client gets the same-member `503`
instead; otherwise the held bytes are replayed verbatim and the stream
continues live. End of stream, a read error, a prefix past 1 MiB, or 15 s
without a decision passes through unchanged — the time bound keeps a stalled
upstream from withholding headers, which Codex's own idle timeout needs to
start. A failure after output has started is not recoverable this way and
reaches the client as before. The active member and exhaustion state are
unchanged.

The **switch** flavour: the gateway has already advanced the sticky pointer
to another member, so the client's retry resolves to it and succeeds,
rebuilding the cache once on the new account. `503` is a transient "retry"
signal, deliberately distinct from a `429` — Claude Code and any
non-trivial client retry it.

The **pool dry** flavour: there is nothing to switch to, so the gateway
returns the precise wait until the soonest member resets (read from the
upstream `anthropic-ratelimit-unified-reset` header when present, otherwise
a conservative 5-hour window). It is a `503`, not a `429`, on purpose: a
`429` surfaces to Claude Code as a hard rate-limit error that ends the
turn, whereas a `503` is a transient signal it retries — so the agent
auto-resumes once the advertised window elapses instead of the client
giving up while the gateway already knows exactly when a member recovers.
An exhausted mark clears automatically once its reset time passes — or
earlier, the moment the polled quota store reports the member fresh and
non-blocking (see [Store-driven reconciliation](#recovery-probing-for-parked-members)).
This matters for backends whose `429` reset overshoots the real quota
window (Z.ai's `unified-reset` runs hours past its dashboard 5-hour reset):
the live park no longer holds the pool in `429` until that stale reset. The
reconciliation is backend-agnostic and self-correcting — if a forwarded
request still genuinely `429`s, its blocking headers refresh the store and
the member re-parks.

**Statusless quota windows** (issue #316). A full utilization snapshot from a
provider without per-window status (Z.ai, MiniMaxi / Ark, or Codex) is not by
itself proof that the provider has stopped serving. The member stays eligible,
and `POST /_gateway/clear` does not re-create a park from that snapshot alone.
A fresh full window becomes exhaustion evidence when the original upstream
response is non-successful, regardless of whether it is 429, 503, or 500; the
gateway checks this before rewriting the response. The park ends at that
window's future reset, or at `as_of + 5 h` when the reset is missing or unusable.
Only eligible chat windows count: Z.ai's monthly `TIME_LIMIT` window remains
excluded. A later successful response or a failed response with a sub-cap or
stale snapshot does not create a quota park. Status-bearing Anthropic windows
keep their existing rule: `rejected` blocks, while `allowed` and
`allowed_warning` remain eligible even at 100%.

The **z.ai throttle absorbed** flavour: a z.ai proxy `429` below a fresh full
eligible quota window is the `1302` "Rate limit reached for requests"
concurrency throttle (emitted when the GLM Coding Plan concurrency cap — often
as low as 1 — is hit). The gateway absorbs it, leaves the member in rotation,
and never lets the upstream `1302` message reach the client. With a fresh full
5h window, the same failed response confirms exhaustion and triggers failover.
Claude Code retries the transient `503` transparently instead of stopping on
the passed-through `429`.

The absorb holds only while the poller vouches for the member: a z.ai `429`
looks the same on the wire whether it is the throttle or a spent quota, and
the poller's dashboard read is what tells them apart. When the pool's poller
liveness reads stale (the same `stale` verdict `/_gateway/pool` reports — no
successful poll within three intervals, or none yet), the `429` instead parks
the member for the conservative 5-hour window and fails over; a pool with no
other member returns the **pool dry** `503` with its long `Retry-After`
(issue #249). The park is shared with every pool holding the same nick. The
triggering response's own quota headers cannot release it; a fresh non-blocking
snapshot observed afterwards (the poller recovering), a healthy recovery probe,
`POST /_gateway/clear`, or the 5-hour bound does.

The **Anthropic rate-limit back-off** flavour: a transient per-minute
throttle (`rate_limit_error` for the RPM/ITPM/OTPM throughput limit,
distinct from the 5h/7d quota window) clears in seconds and the *same*
member serves again, so the gateway backs off without switching or
parking. It is identified by the rate-limit signature — an upstream
`retry-after` and/or the legacy `anthropic-ratelimit-requests-*` /
`-tokens-*` per-minute headers — which separates it from a genuine
quota-window `429` (`unified-5h-status` and/or `unified-7d-status` is `rejected`, which parks) and from a
policy `429` (no rate-limit headers, e.g. an "unsupported third-party
client" rejection, which forwards the upstream body on a `503` with the
fixed 1 s hint). The per-minute headers are read only to classify the
response; they are never stored (they are a throughput rate, not the
subscription budget).

The **ChatGPT-Codex metered-429 exhaustion** flavour (issues #304, #314): a
`chatgpt.com` member (ChatGPT-subscription seats hitting the Codex backend)
meters its plan windows on every response via the `x-codex-*` family instead
of `anthropic-ratelimit-*` headers, and signals this direct depletion path as
a `429` carrying a `x-codex-{primary,secondary}-used-percent` at the cap. That
signature parks the member — a precise park until the latest contributing
window reset, with a conservative 5-hour bound for any capped window whose
reset is missing or unreadable — and fails over; the `429` becomes the
standard switch/pool-dry `503` described above, so Claude Code retries
rather than ending the turn. A `429` carrying only
`x-codex-rate-limit-reached-type: usage_limit_reached` with sub-cap windows
is not depletion: it is absorbed as a same-member transient `503` throttle
(`Retry-After` in the 1–3 s band, honouring an upstream `Retry-After`
clamped into it) so the seat stays in rotation — the earlier
park-on-marker-alone behavior stranded the last enabled seat of a
one-member pool until a manual `POST /_gateway/clear` (issue #314). Three
guardrails keep the classification honest: it applies **only** to
`chatgpt.com` members (any other vendor's lookalike headers are ignored), a
Codex `429` carrying **no** metered signature keeps the policy-`429`
behavior (forwarded body on a `503`, no park, no failover) even when the
quota store already holds a capped snapshot for the seat, and a park whose
bound contains any fallback contribution is protected from store
reconciliation so the seat stays parked for its full bound (or until
`POST /_gateway/clear`). The `x-codex-*` windows also feed the quota store
(see [Reading a pool's quota](#reading-a-pools-quota)), and the headers are
stripped from every synthetic `503` alongside the Anthropic rate-limit
family. Separately, Codex follows the statusless-window rule described above;
that path can park on any original upstream non-2xx response and does not
require a `429`.

Each switch is logged server-side as one line — `auto[auto]: a -> b (a hit
429)`, prefixed with the pool name — naming members only, never
credentials or the rejected selector value.

#### Model-scoped limits

Anthropic can reject one model family on a seat whose 5-hour and 7-day windows
still allow traffic (issue #435). The `429` then names a scoped claim, such as
`seven_day_overage_included`, and may carry a scoped window, such as
`anthropic-ratelimit-unified-7d_oi-*`. The other models keep working on that
seat.

The gateway parks the seat **for that family only**. Later requests for the
family go to the first available member in effective order that is not parked
for it. The sticky pointer, worker assignments, and requests for other models
do not change.

- **Family.** The first alphabetic word after `claude-` in the request's
  `model`: `claude-fable-5-1` is `fable`, `claude-3-5-sonnet-20241022` is
  `sonnet`. Any other name is its own family.
- **Classification.** Native `api.anthropic.com` members only. The unified
  status must be `rejected`, and the scoped window or claim must be the reason.
  If the 5-hour or 7-day window rejects too, the whole seat is also parked,
  until that window's own reset. A `429` that merely reports a scoped window is
  still a throttle.
- **End of the park.** The latest reset among the rejected scoped windows, else
  `unified-reset`, else 5 hours. A missing or past reset is not used. A
  successful response for the family or `POST /_gateway/clear` ends it early. A
  re-probe does not: its Haiku request proves nothing about another family.
- **Scope.** The park is stored under the nick, so every pool that holds the
  seat sees it.
- **No member left.** When every available member is out for the family, the
  client receives the upstream `429` with its rate-limit headers. A retry would
  not help, and the client can switch models. Such a request goes to the member
  whose family park ends first.

A body that is missing, not JSON, without a top-level `model`, or over 128 MiB
has no family. It is forwarded unchanged and routed as if this feature did not
exist.

### Reading a pool's quota

`GET /_gateway/quota?backend=<pool>` returns the active member's snapshot
plus an `active_backend` field naming the member it resolved to:

```bash
curl http://127.0.0.1:8080/_gateway/quota?backend=auto
```

```json
{
  "backend": "b",
  "active_backend": "b",
  "unified_status": "allowed",
  "unified_5h_utilization": 0.05,
  "as_of": "2026-06-14T13:42:11.038Z"
}
```

`backend` is the quota store key — the member nick — under which the
shared `quota.Store` files the most recent snapshot for this member;
`active_backend` is the member nick. Because `active_backend` changes
alongside the snapshot, a sudden utilization jump (e.g. 99% → 5%) on a
switch is self-explained: the gateway moved to a fresher account. An
unknown pool returns `200` with an empty snapshot. Pools whose members do
not report `anthropic-ratelimit-unified-*` (API keys, most non-native
vendors) return empty snapshots — failover still works off the real `429`.
Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark backends are one exception: a
background poller fills their snapshots from each provider's own quota
endpoint (see [Proprietary quota polling](#proprietary-quota-polling)).
ChatGPT-Codex members (`chatgpt.com`) are the other: their `x-codex-*`
metered windows are parsed off every response and filed under the same 5h/7d
fields, poller-style (no status), together with the window length the
upstream reported — `unified_5h_window_minutes` / `unified_7d_window_minutes`
(issue #304).

The endpoint is `GET`-only; any other method returns `405` with an
`Allow: GET` response header.

### Inspecting pool health

`GET /_gateway/pool` returns the full member roster for every configured
pool. With `?pool=<name>` it narrows to a single pool; without the
parameter it returns all pools in sorted order.

```bash
curl http://127.0.0.1:8080/_gateway/pool?pool=auto
```

```json
{
  "pool": "auto",
  "active": "b",
  "poller": { "last_success": "2026-07-13T11:58:42Z", "consecutive_failures": 0, "stale": false },
  "members": [
    { "nick": "a", "status": "exhausted", "exhausted_until": "2026-06-15T18:00:00Z", "snapshot": { ... }, "disabled": false, "parked": true  },
    { "nick": "b", "status": "serving",   "exhausted_until": null,                   "snapshot": { ... }, "disabled": false, "parked": false },
    { "nick": "c", "status": "idle",      "exhausted_until": null,                   "snapshot": null,    "disabled": false, "parked": false },
    { "nick": "d", "status": "disabled",  "exhausted_until": null,                   "snapshot": null,    "disabled": true,  "parked": false }
  ]
}
```

**`status`** values:

| Value | Meaning |
|-------|---------|
| `serving` | An available routing target: the global sticky target at every concurrency, or at concurrency above 1 an additional member with an assigned worker inside the current window. `disabled` and `exhausted` take precedence. This describes routing eligibility, not an in-flight request. |
| `exhausted` | Unavailable — either a recorded failed-response park or a status-bearing rejected store window; `exhausted_until` is the bound |
| `idle` | Healthy but not currently serving. Being inside the worker window without an assigned worker is eligibility, not serving. |
| `disabled` | Taken out of selection and failover by the runtime disable toggle — `disabled` outranks every other state, so a disabled member always reports `disabled` regardless of its quota |

The top-level `active` field remains the single global sticky nick. It is not a
list of all serving members.

`exhausted_until` is an RFC 3339 timestamp when `status == "exhausted"`,
`null` otherwise. `snapshot` is the same `quota.Snapshot` object
`/_gateway/quota` returns, or `null` when no snapshot has been recorded
for that member yet. Its `unified_scoped` and `model_parks` fields show
[model-scoped limits](#model-scoped-limits). A member out for one family keeps
its normal `status` and `parked: false`, because it still serves other models.

**`parked`** is `true` only when a recorded failed-response or credential park
is currently holding the member out of rotation (present, reset not yet elapsed,
and not reconciled away by a fresh healthy store snapshot). It is the precise gate for the per-nick
"clear park" escape hatch — distinct from `status: "exhausted"`, which also
covers a status-bearing rejected store window that clearing a recorded park cannot move. The UI
shows the "Clear park" button only on a member with `parked: true` or a live
entry in `model_parks`, and the
"Reset & re-probe" button on every enabled member that is `parked: true` or
`status: "exhausted"` (see [Re-probing a member](#re-probing-a-member)).

**`disabled`** is `true` when the member has been taken out of selection and
failover by the runtime disable toggle (`POST
/_gateway/pool/{name}/member/{nick}/disable`, see below) — the same source
the `status: "disabled"` string derives from, so the two can never disagree.
The UI's per-member toggle reads this on every poll to stay in sync with an
out-of-band disable (another tab, the API, another operator).

**Caveat for Anthropic/Claude members:** quota state is learned only from real
proxied responses. A request-level `401`/`403` can additionally trigger one
bounded credential check, but that status-only result is not merged into the
quota store. An idle or never-active member will have `snapshot: null` or a
stale value; quota-refresh probing would start a new session and consume
quota.

**`poller`** is the per-pool liveness observation (issue #247) for pools
the background poller tracks (Z.ai / ZhipuAI, MiniMaxi, Volcengine Ark).
It is **omitted entirely** for untracked pools — Anthropic and any
provider without a registered proprietary quota endpoint carry no `poller`
key, so an Anthropic-only deployment sees no delta. `last_success` is
`null` for a never-polled pool and an RFC 3339 timestamp after the first
successful poll. `last_error` / `last_error_at` populate only after a
failure; `consecutive_failures` resets to zero on success. `stale` is
the derived verdict — `true` when no successful poll has arrived in
`StaleAfterIntervals × poll_interval` (default 3 × 2 minutes), or when
the pool has never been polled. The UI renders a per-pool badge whose
colour and label track this state ("poller ok" / "poller stale" /
"poller failing (Nx)" / "never polled").

`?pool=<unknown>` returns HTTP 404. The endpoint is `GET`-only; non-GET
returns `405` with `Allow: GET`.

### Recent activity

`GET /_gateway/activity` returns a rolling, in-memory view of per-endpoint
request health over the last 60 one-minute buckets. It turns the same signal
the per-request log line carries (`path`/`status`/`duration`) into a temporal
series the point-in-time `health`/`quota`/`pool`/`config` endpoints don't
expose. It records only `path`/`status`/`duration` — never bodies, headers, or
credentials — and is **ephemeral**: in memory only, lost on restart, no
persistence.

```bash
curl http://127.0.0.1:8080/_gateway/activity
```

The response is a JSON object keyed by request path; each value is a
chronological array of up to 60 points:

```json
{
  "/v1/messages": [
    {
      "bucketStart": "2026-07-13T12:00:00Z",
      "volume": 42,
      "errors": 1,
      "errorRate": 0.0238,
      "latency": { "p50Ms": 820.5, "p95Ms": 2140.0, "maxMs": 4102.7 }
    }
  ]
}
```

`errorRate` is `errors / volume`; a non-2xx response counts as an error. A
request whose response breaks off partway is always counted in `volume` and
latency. It counts as an error when the upstream side broke it, whatever
status was already sent, and never when the client disconnected. Latency
percentiles are nearest-rank over a bounded per-bucket sample; for streaming
`/v1/messages` they are **full end-to-end (SSE) wall time**, not
time-to-first-byte. Memory is bounded regardless of traffic — a fixed bucket
ring, a per-bucket cap on distinct paths (overflow folds into an `(other)`
key), and a fixed latency sample ring. `/_gateway/*` requests (the dashboard's
own polling) are excluded. The endpoint is `GET`-only; non-GET returns `405`
with `Allow: GET`. The management UI renders this as a "Recent activity
(60 min)" panel that refreshes on the normal poll cadence.

### Runtime pool configuration

Priority order, per-member enable/disable, and pool membership can be changed
at runtime, without a restart, through the endpoints below. This is for
operating a pool mid-incident — taking a draining account out of rotation,
reordering preference, or adding a fresh account — when editing config and
restarting is the wrong tool.

| Method & path | Effect |
|---------------|--------|
| `GET /_gateway/config` | Effective configuration for every pool, **credentials redacted** |
| `GET /_gateway/quota?backend=<pool>[&worker=<worker>]` | Read the selected member's quota snapshot. A valid worker returns only an already-recorded affinity at concurrency above one; an unknown or invalid worker, a concurrency-one pool, or no worker parameter falls back to the sticky member. This view is read-only and never creates an assignment. |
| `GET /_gateway/debug` | Current request-logging state: `{"log_requests": bool}` (issue #301). |
| `POST /_gateway/debug` | Hot-toggle request logging on a running gateway; body `{"log_requests": true\|false}` (field required, missing → `400`). Takes effect on the **next request** — no restart, no dropped connections — and flushes to `aqg.json`'s `debug.log_requests` via the same debounced write every mutation uses, so it survives restart. In env-only mode the toggle is in-memory only and the response says so (`X-AQG-Persistence: env_only`). Non-GET/POST returns `405`. The dump itself is the stderr request dump described under `AQG_DEBUG_LOG_REQUESTS`: credentials redacted, bodies truncated. |
| `POST /_gateway/pool` | Create a pool at runtime; body `{"name": "...", "mode": "plain"}` (`name` required; `mode` is optional, and legacy `"plain"` remains accepted as an alias for the single pool model). Unsupported mode values return `400`. A runtime pool has no pool-level `base_url`; each member resolves its own via `AddMember`'s fallback chain. To atomically create the first member, include optional `nick`, `credential`, and `base_url`; validation failure creates neither resource. A nick known in another pool may omit `credential` under the same rule as adding a member: a `base_url` the nick is not declared with needs the credential (`400` otherwise). Returns `201` with `{"pool": "<name>"}`. The pool starts empty; a name that collides with an env-defined or existing runtime pool returns `409`. Persisted and re-instantiated on restart. |
| `DELETE /_gateway/pool/{name}` | Remove a pool. The pool must be **empty** — drain members first via `DELETE .../member/{nick}`; a pool that still has members returns `409` (no cascade, so no persisted credential is silently discarded). Returns `200` `{"status": "ok"}`; an unknown pool returns `404`. Deleting the last pool is allowed (routing then fails closed with `403` unknown selector). Persisted: a deleted pool does not reappear on restart. |
| `POST /_gateway/pool/{name}/rename` | Rename a pool in place; body `{"name": "<new>"}` (required, normalized server-side). Carries the pool's members, disabled flags, and declared priority over to the new key. Sticky pointer, exhausted marks, and local-snapshot observations follow member nicks; worker affinities and their first-use cursor follow the controller and persist under the renamed pool key. Returns `200` `{"pool": "<new>"}`. Empty / identical-after-normalize new name → `400`; unknown old pool → `404`; new name collides with a different existing pool → `409`. Persisted: the next config-roundtrip restart restores the rename under the new key. **Caveat for env-only mode** (`AQG_CONFIG` unset, no `aqg.json`): the config writer is a no-op, so the rename is runtime-only and reverts to the env-declared name on restart — same constraint `AddPool`/`AddMember` already carry. |
| `POST /_gateway/pool/{name}/priority` | Set the declared member order; body is a JSON array of nicks, highest ranked first. Partial lists append unlisted members in sorted order. Posting `[]` clears the declaration and restores sorted nick order. |
| `POST /_gateway/pool/{name}/concurrency` | Set worker concurrency at runtime; body `{"concurrency": N}` with integer `N >= 1`. Values above the member count are accepted, as in config. Unknown pool → `404`; invalid value → `400`. A changed window reassigns affected workers on their next namespaced request and is written to `aqg.json` when config-file persistence is enabled. |
| `GET /_gateway/pool` | Live member status. Each member includes `in_window` (whether it is in the current worker window; always `false` at concurrency `1`) and sorted `workers` (live worker observations targeting it, omitted when empty). Observations expire after one hour idle in both modes; at concurrency `1` the column lists resolved workers, while above `1` affinities outside the window remain listed until the worker's next request. Last-seen times are not persisted; loaded affinities receive a fresh hour. |
| `POST /_gateway/pool/{name}/member/{nick}/disable` | Take a member (static or runtime-added) out of selection and failover. Disabling the sticky member moves `active` at once to the first available member in effective order, or to the enabled member that resets soonest when none is available |
| `POST /_gateway/pool/{name}/member/{nick}/enable` | Return a disabled member (static or runtime-added) to rotation |
| `POST /_gateway/pool/{name}/member/{nick}/reprobe` | Re-query upstream quota for one member now, merge the fresh snapshot, and reconcile its park; see [Re-probing a member](#re-probing-a-member). Non-POST → `405`. |
| `POST /_gateway/pool/{name}/member/{nick}` | Add a runtime member; body `{"credential": "...", "base_url": "...", "placement": [...]}`. `credential` and `base_url` are each optional when the nick is already a known subscription in another pool (resolved independently; ambiguous → `400`). Without `credential`, a given `base_url` must equal one the nick is already declared with, else `400`. `placement` is a JSON array of nicks (highest ranked first, must include the added nick) and is **required** when the target has an explicit order and no existing slot for that nick; rejected (`400`) for targets using the sorted default. Persisted with its credential. Add `"upsert": true` to request the CLI-safe atomic add/replace contract: credential is required; an identical existing credential is a no-op, a different credential may replace only an unshared nick, and the existing base URL, priority, and disabled declaration are retained. Without `upsert`, an existing nick remains a `409`. |
| `POST /_gateway/pool/{name}/member/{nick}/move` | Move a subscription to another pool; body `{"to": "<pool>", "placement": [...], "force": false}`. |
| `DELETE /_gateway/pool/{name}/member/{nick}` | Remove a member (static or runtime-added) from selection |

```bash
curl http://127.0.0.1:8080/_gateway/config
curl -X POST http://127.0.0.1:8080/_gateway/pool \
  -d '{"name": "spare"}'
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/priority -d '["b","a"]'
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/member/a/disable
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/member/a/enable
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/member/d \
  -d '{"credential": "sk-ant-...", "base_url": "https://api.anthropic.com"}'
# add into an explicitly ordered pool — placement is required for a new slot
curl -X POST http://127.0.0.1:8080/_gateway/pool/priority/member/d \
  -d '{"credential": "sk-ant-...", "placement": ["d", "a", "b"]}'
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/member/d/move \
  -d '{"to": "spare"}'
curl -X DELETE http://127.0.0.1:8080/_gateway/pool/auto/member/d
# delete a pool (must be empty — drain its members first)
curl -X DELETE http://127.0.0.1:8080/_gateway/pool/spare
# rename a pool in place — membership and runtime observation follow
curl -X POST http://127.0.0.1:8080/_gateway/pool/auto/rename -d '{"name":"primary"}'
# hot-toggle the request dump on a running gateway — no restart (issue #301)
curl -X POST http://127.0.0.1:8080/_gateway/debug -d '{"log_requests": true}'
```

**CLI management.** The same runtime operations are available without putting a
credential in argv, the process list, or shell history:

```bash
agent-quota-gateway pool add byok
agent-quota-gateway pool ls
agent-quota-gateway pool ls --json
printf %s "$KEY" | agent-quota-gateway member add byok zai \
  --base-url https://api.z.ai/api/anthropic --credential-stdin
agent-quota-gateway member rm byok zai
```

Commands target `LISTEN_ADDR` (or `127.0.0.1:8080` when it is unset); use
`--gateway http://host:port` to select another running gateway. `pool ls` is
credential-free, including its JSON form. `member add` always sends the
credential through stdin, also for a nick another pool already holds, so the
API's rule for omitting `credential` never applies to it. It uses the atomic
`upsert` contract: repeating the same credential is a no-op, while rotation is
accepted only for a nick that is not shared by another pool. Rotation releases a
credential-rejection park left by the old credential and keeps quota parks, so a
repaired member can serve again at once. Existing base URL, priority, and disabled state are preserved; a
supplied `--base-url` is used only for a new nick. For a new nick
in an explicitly ordered pool, the CLI reads the redacted effective priority
order and appends the nick at the end. A missing member removal is a successful
no-op. Exit codes are `0` for success/no change, `1` for a gateway refusal,
`2` for usage errors (including empty stdin), and `3` when the gateway cannot
be reached. Management commands never start a server.

`GET /_gateway/config` returns one object per pool — the expanded declared
order in `priority` when one exists, and per-member `nick` / `base_url` /
`disabled` / `status`. With no declaration, `priority` is omitted or empty
even though routing uses sorted nick order. The `members` array remains sorted
by member nick. **No credential ever appears** in the response, a log, or an
error.

```json
[
  {
    "pool": "auto",
    "priority": ["b", "a", "c"],
    "members": [
      { "nick": "a", "base_url": "https://api.anthropic.com", "disabled": true,  "status": "disabled" },
      { "nick": "b", "base_url": "https://api.anthropic.com", "disabled": false, "status": "serving" }
    ]
  }
]
```

**Write-through to the config file.** Runtime changes mutate the config
registry, not a separate overlay (issue #198). Under the hood the gateway
builds a fresh, fully-validated registry (copy-on-write) and swaps it in
atomically, so the hot read path stays lock-free; the change is then flushed to
`aqg.json` (debounced atomic write at 0600). Priority sets the pool's order, and
a disabled flag removes a member from selection (like an exhausted member, but
operator-set and never auto-cleared) — both are ordinary config fields now, so
they survive restart because the gateway re-reads the same `aqg.json`. Every
mutation is re-validated by the same rules as a startup load (including the
nick↔credential bijection), so an invalid change is rejected and the prior
config is kept. In env-only mode (no config file) mutations are in-memory only
and every successful mutation response carries the
`X-AQG-Persistence: env_only` header plus a `persistence: "env_only"` body
field so the API caller sees the durability state directly.

**Watching for a lagging flush.** The debounced write to `aqg.json` can lag
or fail while the in-memory registry has already moved on. When it does,
`GET /_gateway/config` sets an `X-AQG-Unsaved-Config: true` response header,
and `GET /_gateway/health` adds `unsaved_config_changes: true` to its body
(see [Health](#health)). Either signal means on-disk config trails memory, so
a restart could lose runtime mutations — including credentials — that have not
yet reached disk. A failed write is retried automatically, with no further
change needed: after 1 s, then at doubling intervals of at most 60 s until one
succeeds, and once more on a clean shutdown. The signal therefore clears within
about a minute of the disk recovering; if it persists, look for `configfile:`
errors on stderr.

**Knowing you are in env-only mode (issue #246).** When no config file is
configured (no `--config` flag, no `AQG_CONFIG`, no `./aqg.json`), the
gateway runs in env-only mode and no runtime mutation is persisted. Every
`/_gateway/*` response that reports config durability now distinguishes
this case from both a clean save and a failed flush:

- `GET /_gateway/health` returns
  `{"status":"ok","persistence":"env_only"}` (additive body field; status
  stays 200, `status` stays `"ok"`).
- `GET /_gateway/config` adds a response header
  `X-AQG-Persistence: env_only`.
- Every successful runtime mutation (create/delete/rename pool, set
  priority, disable/enable/add/remove/move member) adds the same
  `X-AQG-Persistence: env_only` header and a `persistence: "env_only"`
  body field on its 200/201 response, so an operator hitting the API
  directly sees the change is in-memory only.

In persisted mode those same responses carry
`X-AQG-Persistence: persisted` and no `persistence` body field — the
documented default stays byte-identical for clean saves, and the legacy
`X-AQG-Unsaved-Config: true` header continues to fire only on flush
failure.

A priority reorder does **not** force the pool off a healthy active member
(prompt-cache preservation is unchanged): the new order takes effect on the
next failover and on reset-driven preempt-back. Validation: an unknown nick
returns `400`, and an unknown pool returns `404`. All error bodies are
credential-free.

**Adding and removing members.** `POST /_gateway/pool/{name}/member/{nick}`
adds a runtime member. The JSON body is `{"credential": "...", "base_url": "...",
"placement": [...]}`:

- `credential` — optional when the nick is already a known subscription in
  another pool; the gateway resolves it by scanning all other pools for the same
  nick. Required when the nick is new (not found in any other pool). The
  nick↔credential bijection guarantees the same nick carries the same credential
  everywhere, so cross-pool resolution is unambiguous; supplying a *different*
  credential for a nick that already exists elsewhere is rejected with `400`.
  A stored credential is reused only for an upstream the nick is already declared
  with: when the request omits `credential` and gives a `base_url`, that URL must
  exactly equal the nick's `base_url` in another pool (any one of them, if they
  differ). Otherwise the answer is `400` and the request must carry the
  credential, so a mistyped URL cannot receive it.
- `base_url` — optional with the same fallback chain as before: omitting it falls
  back to the other-pool resolution (same logic), then to the existing members'
  URL **only when every existing member already agrees on one effective
  upstream** — in a mixed-provider pool (issue #248) the first member's URL is
  alphabetical, not authoritative, so it is not borrowable. When no URL is
  resolvable (a pool with no members, or one whose members disagree), the member
  falls back to the **gateway default upstream** (`ANTHROPIC_BASE_URL`, default
  `api.anthropic.com`; issue #302) — adding a fresh credential to a Claude pool
  needs no explicit `base_url`. The fallback is recorded as the member's resolved
  URL, so `aqg.json` stays self-describing. Returns `400` if the base_url is
  ambiguous across other pools.
- `placement` — a JSON array of nicks, highest ranked first; **must include**
  the added nick. Required when the target has an explicit order — there is no
  implicit insertion position. Rejected with `400` for targets using sorted order.

On success the member is written through to the config file *with its
credential* (mode `0600`) and re-read at startup. Status codes: `200` on
success; `400` on a missing or empty nick, invalid JSON body, missing credential
(nick not in any other pool), a credential conflicting with the nick's existing
credential (bijection), invalid `base_url`, ambiguous `base_url` across pools,
a `base_url` the nick is not declared with when `credential` is omitted,
missing `placement` for an explicitly ordered target with no existing slot, unknown nick in
`placement`, `placement` not containing the added nick, duplicate nick in
`placement`, or `placement` supplied for a sorted-default target; `404` on an
unknown pool; `409` when the nick is already a member.
`DELETE /_gateway/pool/{name}/member/{nick}` removes a member from selection and
returns `200`; `404` on an unknown pool and `400` on a missing nick or a nick not
present in the pool. Removing the active member moves `active` at once to the
first available member in effective order, or to the enabled member that resets
soonest when none is available; `active` is empty when no enabled member remains.
All error bodies are credential-free.

Removal is **permanent and survives restart**: the member is deleted from the
config file, so a fresh start reading `aqg.json` never sees it (there is no env
value to resurface it — the root cause of the old revert bug, #197). A removed
member is omitted entirely from both `/_gateway/config` and `/_gateway/pool`,
not merely flagged disabled, and is never selected for routing. Any removed
member can be re-added with `POST .../member/{nick}`, which writes it back into
the config.

Removing the **last** member drains the pool to a valid zero-member pool — this
holds for a vendor pool with its own `base_url` (`z-ai`, `minimax`, …) just as
it does for a default-upstream pool; the drained pool persists and is refilled
with `POST .../member/{nick}` (which requires an explicit `base_url` for an empty
pool, re-establishing the vendor upstream).

**Deleting a pool.** `DELETE /_gateway/pool/{name}` removes a pool entirely,
closing the create/delete lifecycle `POST /_gateway/pool` opens. The pool must
be **empty first**: a pool that still has one or more members returns `409` with
a message naming the drain-first requirement — there is no cascade or `?force`,
so a delete never silently discards a persisted credential (drain the members
with `DELETE .../member/{nick}`, then delete the pool). An unknown pool returns
`404`; success returns `200` `{"status": "ok"}`. Deletion writes through to
`aqg.json`, so a deleted pool does not reappear on restart. Any empty pool is
deletable regardless of whether it originated from env or a runtime create —
post-#198 every pool is a config entry with no persisted origin distinction.
Deleting the **last** pool is permitted and leaves the gateway with zero pools;
routing afterward fails closed with `403` unknown selector, exactly as an
unknown pool always has.

**Moving a subscription between pools.** `POST
/_gateway/pool/{name}/member/{nick}/move` relocates a subscription from `{name}`
to the pool named in the body. It is the same write-through machinery: a remove
from the source plus an add to the target carrying the source member's
credential and resolved `base_url`, all in one atomic config update, so the move
survives restart. The JSON body
is `{"to": "<pool>", "placement": [...], "force": false}`:

- `to` (required) is the target pool. Moving to the same pool returns `400`.
- `placement` is an explicit member order (highest ranked first, comma/array) that
  **must include** the moved nick. It is **required** when the target is a
  pool with an explicit order and has no existing slot for the nick — there is no implicit
  top/bottom/sorted insertion. It is not accepted for a target using sorted order
  (`400`) and is unnecessary when overwriting an existing same-nick slot (the
  slot is preserved).
- `force` confirms an overwrite when the target already has a member with the
  same nick but a different resolved `base_url`. (The credential cannot differ:
  the nick↔credential bijection guarantees one credential per nick, so a
  same-nick conflict is always a `base_url` difference.)

Conflict handling: a same-nick target whose resolved `base_url` matches is
silently overwritten in place (the slot is preserved); a differing `base_url`
returns `409` until `force: true` is sent.

A move never resets the `disabled` flag. In a pool that does not have the nick
yet, the member arrives with the source's flag, so a disabled member stays out of
rotation. An existing same-nick slot keeps its own flag, whatever the source's
is; `force: true` replaces only the `base_url`.

The move does **not** force the target off a healthy active member; the new order
applies on the next selection event. If the member was active in the source pool,
the source's `active` moves as it does on a removal. Status codes: `200` on success; `400` on a missing/empty `to`, a
same-pool move, a missing source member, or an invalid/absent placement; `404`
on an unknown source or target pool; `409` on an unresolved same-nick conflict.
All error bodies are credential-free.

> **Shared mode:** these are **write** endpoints. In shared mode (see below)
> any client that can reach the port can reorder priority, disable,
> remove, or **move** members, or **add** a member — injecting a credential and a
> new upstream of their choosing. This is a sharper exposure than the read-only
> quota view. The network ACL/firewall restricting this port is the only gate;
> the gateway adds no auth of its own.

#### Clearing recorded parks

**Clearing recorded parks.** `POST /_gateway/clear` drops recorded parks so
an over-parked member becomes selectable again without waiting out the park or
restarting:

| Query | Effect |
|-------|--------|
| _(none)_ | Clear every pool's recorded parks |
| `?pool=<name>` | Clear that one pool's recorded parks |
| `?pool=<name>&nick=<nick>` | Clear only `<nick>`'s recorded park — the per-nick escape hatch for a single over-parked member, leaving the rest of the pool parked |

```bash
curl -X POST 'http://127.0.0.1:8080/_gateway/clear'                    # all pools
curl -X POST 'http://127.0.0.1:8080/_gateway/clear?pool=auto'          # one pool
curl -X POST 'http://127.0.0.1:8080/_gateway/clear?pool=auto&nick=a'   # one member
```

It clears the recorded park, including the member's
[model-scoped parks](#model-scoped-limits). Those are stored under the nick, so
clearing them frees the seat in every pool that holds it. A full statusless
snapshot alone does not recreate it; a later non-success upstream response can park the member again when a
fresh eligible window is still at the cap. The per-nick form responds
`{"pool","nick","cleared":<bool>}` where `cleared` reports whether a park was actually
present; an unknown pool returns `404 {"error":"pool not found"}`, and a `nick`
with no `pool` returns `400` rather than clearing every pool. This is the
operator override complementary to the automatic recovery in
[Recovery probing for parked members](#recovery-probing-for-parked-members):
use it when the store itself is stale, poll lag holds a park through a recovery
window, or you simply know the member is fine.

**Cross-pool release (issue #254).** A credential-fatal park (`401`/`403`, or
a `429` with no usable reset) is copied to every pool sharing the nick when it
is first observed, so clearing it is symmetric: a clear issued against *any*
one of those pools releases it in all of them, not only the pool addressed —
scoping the release to one pool would leave the operator no way to act on the
fact they just corrected. This does not change *selectability*: a nick still
blocked by a polled quota window in a given pool stays unavailable there after
the clear (only the reactive part was ever in scope). Both the pool-level and per-nick responses gain a `released_in` field naming
the sibling pools a clear also freed a nick in, present only when a
propagated park actually released elsewhere. The per-nick response names the
pools directly; the pool-level response maps each released nick to the pools
it was freed in (a whole-pool clear can release several nicks at once):

```json
{"pool":"auto","nick":"ccz","cleared":true,"released_in":["chn","minimax"]}
{"pool":"auto","cleared":["ccz"],"released_in":{"ccz":["chn","minimax"]}}
```

#### Re-probing a member

A member can be held out of rotation by a stored quota snapshot rather than a
recorded park: a `429` that wrote `unified_7d_status: "rejected"` with a reset
days out reports `status: "exhausted"`, `parked: false`. If the upstream
subscription is reset early, nothing refreshes that snapshot — sticky follows
the pool's other members, so the stranded one is never forwarded to again —
and "Clear park" cannot move it (issue #350).
`POST /_gateway/pool/{name}/member/{nick}/reprobe` (the UI's
"Reset & re-probe" button) queries upstream once for that member:

| Backend | Query |
|---------|-------|
| Poller-tracked (z.ai/Zhipu, MiniMaxi, Volcengine Ark) | The provider's quota endpoint, as the [recovery probe](#recovery-probing-for-parked-members) uses |
| ChatGPT-Codex (`chatgpt.com`) | The Codex weekly-reset hello request (`POST {base}/responses`), reading `x-codex-*` |
| Anthropic and any other provider | One `max_tokens: 1` `POST {base}/v1/messages` (Haiku), reading the unified rate-limit headers |

The Anthropic and Codex queries are real model calls and count, minimally,
against the member's quota — unified headers only arrive on real responses.
The fresh snapshot is merged into the store (absent windows carry forward).
If it no longer rejects, the member's recorded parks are dropped too, both
quota and credential parks, in this pool and in every sibling pool sharing the
nick, and the member rejoins rotation through ordinary selection; no sticky
pointer is moved, and a member disabled in a sibling pool stays disabled.
Volcengine Ark is the exception: its quota query is signed with the `VOLC_*`
pair and proves nothing about the member's key, so a confirmed
credential-rejection park stays in every pool and the answer is
`healthy:false`; use "Clear park" once the key works. If upstream still rejects
— a fresh `429` included — the new window and its reset are merged honestly and
the member stays exhausted until that reset.

```bash
curl -X POST 'http://127.0.0.1:8080/_gateway/pool/auto/member/a/reprobe'
```

```json
{"pool":"auto","nick":"a","healthy":true,"unified_status":"allowed","unified_5h_utilization":0.01,"unified_7d_utilization":0,"unified_5h_reset":"2026-10-11T23:00:00Z","unified_7d_reset":"2026-10-18T10:00:00Z"}
```

`healthy:false` is a successful re-probe after which the member stays out of
rotation: its quota is exhausted, or an Ark credential-rejection park remains. Errors:
unknown pool `404`, unknown nick `400`, disabled member `409`; a failed query
returns `502` with `"credential rejected"` (`401`/`403`), `"no quota signal"`
(a response without quota headers; a non-2xx one adds its status, e.g.
`"no quota signal (upstream status 400)"`), or `"upstream unreachable"`, and leaves the
stored snapshot and every park untouched — a re-probe never records a park.
Concurrent re-probes of the same nick, from any pool sharing it, share one
upstream query; the recovery probe's 30-second cooldown does not apply to a
manual click.

Re-probe and clear both stay: clear drops the recorded park without asking
upstream (use it when you know the member is fine); re-probe asks upstream and
lets the answer decide both the stored snapshot and the park.

A single-file management page is served at `GET /_gateway/ui`. Open it in a
browser to view every pool, its priority order, the global sticky target, and
each member's live status (`serving` / `exhausted` / `disabled` / `idle`), and to
reorder priority, toggle enable/disable, or **clear a single member's live-429
park**. The per-member "Clear park" button appears only on a member the gateway
currently reports `parked: true` or out for a model family; clicking it confirms (it overrides the
gateway's own judgment), clears that one nick, and re-fetches the view. A
"Delete pool" control appears in a pool's header only once that pool is empty
(no members): it calls `DELETE /_gateway/pool/{name}`, confirms, and refreshes
the view — matching the empty-only API, which returns `409` for a pool that
still has members. The per-pool member list self-reconciles with the server on
the status poll (issue #250), so a member added or removed in another tab or
via the API shows up here within one tick without a manual refresh; any text
already typed into the add-subscription form survives the re-render. The page
contains no auth and no build step — it inherits the gateway's trust boundary. In shared mode this exposes
write controls to any client that can reach the port; the network
ACL/firewall restricting the port is the only gate.

The page polls every 3 seconds. When the gateway does not answer, a notice says
so and gives the time of the last good update; the pools, activity and
request-logging panels keep their last known content until a poll succeeds
again. If only part of a poll fails, the notice says that some data could not be
refreshed. An action that gets no answer shows an error naming it; it may still
have been applied, so the next successful poll reloads the configuration.

The version in the header follows the running gateway. When it differs from the
version the page was loaded from, for example after an upgrade, the page offers
a **Reload page** button. It never reloads by itself, so a half-filled form is
not lost.

At concurrency 1, the available global sticky member reports `serving`; the
dashboard shows the Workers column only when the live pool response contains
a worker, and a worker on a non-`serving` member is pending with the title
"moves on next request". At concurrency above 1, additional available
members report `serving` only when they have an assigned worker inside the
current window. The dashboard displays that API status directly in the Status
badge; it keeps worker counts and shows out-of-window assignments as pending.
A member inside the window without an assignment stays `idle`, and `disabled`
or `exhausted` takes precedence. `serving` describes a routing target, not an
in-flight request.

A rolling-window utilization cell (5h or long) renders `-` once its reset has
already elapsed, mirroring what the adjacent reset cell and status badge
already show. Recovery from `exhausted` to `idle` happens by wall-clock; the
quota store keeps the frozen at-cap snapshot until the next real response
rewrites it, so a stale `100%` would otherwise read as live load. The next
request that carries a fresh utilization header repopulates the cell.
Utilization labels use floor precision: `0.995` displays as `99%`, while
exactly `1.0` displays as `100%`.

```bash
curl http://127.0.0.1:8080/_gateway/ui
```

## Layout

- `cmd/agent-quota-gateway/` — service entrypoint and integration tests
- `internal/auto/` — per-pool sticky controllers and the `Pools` router
- `internal/backend/` — pool registry, selector resolution middleware
- `internal/codexhello/` — background Codex weekly-reset hello
- `internal/config/` — env loading and validation
- `internal/proxy/` — reverse-proxy handler and tests
- `internal/quota/` — rate-limit header extraction and snapshot store
- `internal/poller/` — background poller for proprietary quota APIs
- `internal/logging/` — middleware and tests

### Health

A loopback-only liveness probe is exposed at `GET /_gateway/health`. It
returns `200` with a `Content-Type` of `application/json`. The response
carries no upstream reachability check — because the trust model
treats any local process as legitimate — but it does include an
unconditional build-`version` field (issue #309) so operators can
identify the deployed build from the UI without SSH. The body is one of
three shapes (issue #246), each with `version` appended:

| Mode | Body | Meaning |
| --- | --- | --- |
| persisted, clean | `{"status":"ok","version":"<v>"}` | everything saved |
| persisted, lagging | `{"status":"ok","unsaved_config_changes":true,"version":"<v>"}` | the on-disk `aqg.json` lags the in-memory config (a pending or failed debounced flush — issue #198 decision 3) |
| env-only | `{"status":"ok","persistence":"env_only","version":"<v>"}` | no config file is configured; every runtime mutation is in-memory only and is lost on restart |

`<v>` is the same string `./agent-quota-gateway -version` prints:
the build-time stamp wired through `-ldflags "-X main.version=..."`
from `git describe --tags --always --dirty`. The UI header reads it
once on page load; on any fetch failure it renders the literal
`unknown` so the chip never shows empty.

The `unsaved_config_changes` field is the operator's signal that runtime
mutations — including credentials — may not yet be persisted; watch for it
and expect it to clear once a flush succeeds. Failed writes are retried
automatically, at most 60 s apart. The `persistence` field is
the operator's signal that the gateway is in env-only mode and that
runtime mutations will be lost on the next restart; the body is the
canonical surface for this state, and `GET /_gateway/config` advertises
the same state via the `X-AQG-Persistence` response header (see
"Watching for a lagging flush" above).

When the background poller (issue #247) detects at least one tracked pool
with no successful poll for `StaleAfterIntervals × poll_interval` (default
3 × 2 minutes), the response gains the additive field
`"poller_health":"stale"`. The field is **omitted** when every tracked
pool is healthy — its absence means "ok". A tracked pool that has never
been polled, or that is currently sticky on an untracked backend (Anthropic
or any other provider the poller does not recognise), reads stale the same
way: no fresh out-of-band exhaustion signal has arrived. A removed pool, or a
renamed pool's old name, stops counting at the next poll cycle. Anthropic-only
deployments carry no `poller_health` field at all (no tracked pools).

A strict readiness probe should assert on `status` rather than a byte-for-byte
body match. Like `/_gateway/quota`, it is `GET`-only; any other method
returns `405` with an `Allow: GET` response header.

## Security model

In the default mode the trust boundary is the loopback interface.
Everything that can reach `127.0.0.1:8080` is considered authorised, so the
gateway is safe to run alongside a single user account without
authentication. ([Shared mode](#shared-mode-over-tailscale) moves that
boundary to whatever network ACL/firewall gates the bound address — see
that section for the changed model.) The guarantees that follow:

- The gateway owns every credential. Clients never see one — they send a
  pool name (`ANTHROPIC_AUTH_TOKEN` → `Authorization: Bearer <pool>`), and
  the proxy replaces it with the resolved member's real credential on
  every outbound request. The selector is never forwarded upstream and
  never logged or echoed — a client that mistakenly put a real token in
  `ANTHROPIC_AUTH_TOKEN` does not leak it through a rejection.
- A credential and its upstream travel together on the request context, so
  one pool's credential can never be sent to another pool's host.
- Unknown or missing selectors fail closed with `403` before any upstream
  round-trip. There is no silent fallback.
- Request and response bodies are not logged or persisted, and they are not
  inspected beyond the two exceptions in [What it is](#what-it-is). Of the
  request's `model`, only the family of a rejected request is kept: it is stored
  with the quota snapshot and shown on the dashboard, and never logged. The
  logging middleware records only `method`, `path`, `status`, `duration`,
  a request ID, and which side broke an aborted response.
- Credentials live in memory and, when a config file is in use, in the
  `aqg.json` config file at `0600` (issue #198 makes it the single source of
  truth, so it is the credential store — the gateway writes and re-reads it).
  On a systemd deploy it lives in the service `StateDirectory`
  (`/var/lib/agent-quota-gateway/aqg.json`) so the ephemeral `DynamicUser` that
  runs the process can rewrite it on UI mutations; it stays `0600`, readable
  only by that service account. In env-only mode (no config file) the gateway
  keeps **zero credentials on disk**. Config views (`/_gateway/config`) always
  redact credentials regardless.
- Quota snapshots, sticky pointers, worker affinities, and exhausted maps can
  optionally be persisted to a local state file (see `AQG_STATE_FILE` below)
  so state survives a restart. The file contains quota snapshots, routing
  identities, and timing — no credentials — and is `0600` so only the service account can
  read it. There is no telemetry egress.
- The proxy does not issue quota-refresh probes against the Messages API:
  each header-derived snapshot there comes from a real client request. A
  request-level `401`/`403` may still trigger one bounded, status-only
  credential check using the same member credential; its response is not
  merged into the quota store. Other background upstream requests are the
  poller's reads of Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark quota
  endpoints, plus the Codex weekly hello to an eligible member's own
  `chatgpt.com` upstream. Each uses that member's credential (or Volcengine's
  IAM key pair). The hello carries only its fixed gateway-created JSON body;
  it reads nothing from client request or response bodies.
- The listen address is loopback-only by default. `config.validate`
  rejects `0.0.0.0`, and unresolvable names so a misconfigured deployment
  fails closed at startup. The one sanctioned way off loopback is
  [shared mode](#shared-mode-over-tailscale), which accepts a single
  non-loopback, non-wildcard IP literal — Tailscale is the reference
  deployment, but any overlay/LAN address the operator's network trusts
  works the same way.
- In shared mode, `SHARED_WRITE_ALLOW` optionally restricts state-changing
  `/_gateway` requests to listed peer addresses plus loopback (see
  [Restricting admin writes](#restricting-admin-writes)). It is an address
  check on the TCP peer, not authentication.
- A web page on another site cannot change gateway state through your browser:
  a non-`GET`/`HEAD` `/_gateway` request gets `403` unless its
  `Sec-Fetch-Site` is `same-origin` or `none`, or, when that header is absent,
  its `Origin` matches the request's `Host`. Requests with neither header
  (`curl`, the management CLI, scripts) pass. The check is always on, in
  addition to `SHARED_WRITE_ALLOW`.

## Shared mode over Tailscale

By default the gateway is single-machine: it binds loopback and only local
clients reach it. If several machines **intentionally share the same pool
credentials** and want one authoritative view — one sticky pointer, one
failover decision, one quota snapshot across all of them — run a single
gateway instance and let the others reach it over a shared overlay/LAN.

`SHARED_LISTEN_ADDR` accepts any non-loopback, non-wildcard IP literal —
this section uses [Tailscale](https://tailscale.com) as the reference
deployment, but an OpenVPN overlay, a bare RFC1918 LAN, or any other
address your network trusts works the same way; substitute your own
overlay's address and ACL/firewall equivalent below.

Set `SHARED_LISTEN_ADDR` to this device's Tailscale IP (leave `LISTEN_ADDR`
unset — the two are mutually exclusive):

```bash
SHARED_LISTEN_ADDR=100.101.102.103:8080 \
AQG_POOL_AUTO_BACKEND_A=sk-ant-oat... \
AQG_POOL_AUTO_BACKEND_B=sk-ant-oat... \
  ./agent-quota-gateway
```

Other tailnet machines then point Claude Code at that address (the
Tailscale IP or its MagicDNS name):

```bash
ANTHROPIC_BASE_URL=http://100.101.102.103:8080 \
ANTHROPIC_AUTH_TOKEN=auto \
claude
```

One socket serves both the tailnet and the gateway host itself (a
Tailscale IP is a local interface), so there is no separate loopback
listener — a local client on the gateway box uses the same Tailscale
address.

### What "shared" means

This is not a new coordination protocol. The global sticky pointer, worker
affinities, exhausted marks, and quota snapshots live **per process**; shared
mode makes that one process reachable from other machines. Requests without a
worker namespace still use the global sticky pointer. So by definition:

- unnamespaced clients drive the **same** sticky member; namespaced clients
  keep their own healthy worker assignment, while all clients still share
  account quota and member availability;
- a quota failure takes that member out of each pool's availability window,
  so mapped workers are reassigned on their next request without moving
  workers on healthy members;
- `GET /_gateway/quota` returns the one shared view, not a per-machine
  guess.

There is **no per-client fairness or quota partitioning**. The shared 5h
window is first-come: one busy machine can drain it and the others simply
observe the drained state (which is the point — they see the truth). Switch
logs name the member (`auto[auto]: a -> b`) but not which machine drove the
switch.

> Running several **separate** gateway instances against the same
> credentials is **not** an authoritative coordination model. Each instance
> keeps its own sticky pointer, exhausted marks, and quota snapshots, so
> they diverge until each independently draws a `429`. Reactive failover
> still converges each instance to a correct state on its own, but there is
> no shared view. Use one instance in shared mode if you want that.

### The Tailscale ACL is required, not optional

The gateway adds **no authentication of its own** — the identity layer is
whatever overlay/network the operator chose (the deployment's own network
ACL/firewall is the gate). For a Tailscale deployment specifically:
Tailscale's default ACL is *allow-all*: without an explicit ACL, any
tailnet member can reach the gateway port and drive your pools (and read
`/_gateway/quota`). An ACL restricting the port to specific tags is a
**required** part of running shared mode over Tailscale — the same
requirement applies to any other overlay (e.g. an OpenVPN firewall rule
scoped to the gateway port). Tag the gateway host and the clients, and
allow only the client tag to the port:

```jsonc
{
  "tagOwners": {
    "tag:aqg-gateway": ["autogroup:admin"],
    "tag:aqg-client":  ["autogroup:admin"],
  },
  "acls": [
    // Only aqg clients may reach the gateway port; nothing else on the
    // tailnet can. Everything not matched here is denied by this ACL.
    {
      "action": "accept",
      "src":    ["tag:aqg-client"],
      "dst":    ["tag:aqg-gateway:8080"],
    },
  ],
}
```

Apply the gateway tag to the host running the binary
(`tailscale up --advertise-tags=tag:aqg-gateway`) and the client tag to the
consuming machines.

### Restricting admin writes

A port ACL decides who reaches the gateway at all, but every client that
reaches it can also reorder, disable, add, or remove pool members. The ACL
cannot narrow that: fleet clients need `/v1/*`, `/_aqg/w/<nick>/*`, and
`GET /_gateway/quota` on the same port as the admin writes.

`SHARED_WRITE_ALLOW` (file: `shared_write_allow`) closes that gap (issue
#349). List the admin machines' addresses or ranges:

```bash
SHARED_WRITE_ALLOW=100.64.1.2,100.64.1.3
```

On a gateway that already has an `aqg.json`, env is no longer read: add
`"shared_write_allow": ["100.64.1.2", "100.64.1.3"]` to the file and restart.

With it set, any non-`GET`/`HEAD` request under `/_gateway` — pool and member
mutations, `/_gateway/clear`, `/_gateway/debug`, including the same paths
under a `/_aqg/w/<nick>` prefix — from a peer outside the list returns `403`
with `{"error": ...}`, and the state is unchanged. Loopback is always
allowed. All `GET`s and every proxy request still work from anywhere the
ACL admits. The UI still loads for everyone; its write actions show the
`403` message in the error banner.

The check uses the TCP peer address only. `X-Forwarded-For`, `Forwarded`,
and similar headers are ignored: the gateway sits behind no proxy, so those
headers are whatever the client chose to send. In shared mode the startup
log states whether writes are restricted and to which addresses.

### Blast radius

The gateway **holds credentials and never hands them out** — a client that
reaches the socket gets *use* of a pool (it can drive the gateway to call
Anthropic), never the credential itself. That bounds the worst case:

- a **subscription** (`sk-ant-oat…`) pool caps at a drained 5h window,
  which recovers on reset;
- an `sk-ant-api…` (pay-as-you-go) pool caps at **dollar spend**, which
  does not recover.

The gateway does not distinguish pool credential types, which is exactly
why the address boundary is uniform — whatever network the operator
chooses to trust as the shared-mode boundary, not an implicit "the LAN is
always safer than the internet" assumption. `SHARED_LISTEN_ADDR` accepts
RFC1918 and public IP literals alike; the operator is responsible for
gating reachability of the chosen address with their own network
ACL/firewall (loopback and the wildcard address are the only ones the
gateway itself refuses, since neither can express a meaningful boundary).

## Deploying as a systemd service

For an always-on shared-mode instance, run it under systemd on a host that
stays up. The target needs **no Go toolchain** — the binary is a static
`linux/amd64` build shipped over ssh.

For a tagged release, the npm package is the no-checkout install path. It
supports Linux x64/arm64 and macOS x64/arm64; npm rejects other OS/CPU
combinations before installation:

```bash
npm install -g @shukelabs/agent-quota-gateway@<version>
agent-quota-gateway --version
```

Leave out `@<version>` for the stable release, or run
`npm i -g @shukelabs/agent-quota-gateway@beta` for the newest merge (see
[Releasing](#releasing)).

The package includes `deploy/agent-quota-gateway.service` and
`deploy/aqg.env.example` for a systemd setup. After a global install, the
templates are under
`$(npm root -g)/@shukelabs/agent-quota-gateway/deploy`; configure the
environment file before starting the service. The global
`agent-quota-gateway` command is a Node launcher, so do not use that command
as the unit's `ExecStart`: the included unit enables
`MemoryDenyWriteExecute=yes`, which is incompatible with Node/V8. Install the
native Linux package binary at the path expected by the unit instead:

```bash
case "$(uname -m)" in
  x86_64) native_package='agent-quota-gateway-linux-x64' ;;
  aarch64|arm64) native_package='agent-quota-gateway-linux-arm64' ;;
  *) echo "unsupported Linux architecture: $(uname -m)" >&2; exit 1 ;;
esac
npm_root="$(npm root -g)"
root_package="${npm_root}/@shukelabs/agent-quota-gateway"
native_binary="$(
  ROOT_PACKAGE="${root_package}" NATIVE_PACKAGE="${native_package}" node -e '
    const target = `@shukelabs/${process.env.NATIVE_PACKAGE}/bin/agent-quota-gateway`;
    try {
      process.stdout.write(require.resolve(target, { paths: [process.env.ROOT_PACKAGE] }));
    } catch {
      console.error(`native package binary not found: ${target}`);
      process.exit(1);
    }
  '
)"
test -x "${native_binary}" || {
  echo "native package binary is not executable: ${native_binary}" >&2
  exit 1
}
sudo install -m 0755 \
  "${native_binary}" \
  /usr/local/bin/agent-quota-gateway
sudo install -m 0644 \
  "${root_package}/deploy/agent-quota-gateway.service" \
  /etc/systemd/system/agent-quota-gateway.service
sudo install -d -m 0750 /etc/agent-quota-gateway
if ! sudo test -e /etc/agent-quota-gateway/aqg.env; then
  sudo install -m 0600 \
    "${root_package}/deploy/aqg.env.example" \
    /etc/agent-quota-gateway/aqg.env
fi
sudo systemctl daemon-reload
sudo systemctl enable agent-quota-gateway
```

Edit `/etc/agent-quota-gateway/aqg.env` and then start the service as
described below; `ExecStart=/usr/local/bin/agent-quota-gateway` now points to
the native Go binary, not the npm launcher.

For a checkout-based install or an upgrade built from source, run this from a
checkout on a machine that *does* have Go:

```bash
scripts/deploy.sh <ssh-host>        # e.g. scripts/deploy.sh e6420
```

This builds a version-stamped static binary, copies it (plus the unit and a
remote installer) to the host, and under `sudo`:

- installs `/usr/local/bin/agent-quota-gateway` (atomic replace),
- installs `/etc/systemd/system/agent-quota-gateway.service`,
- creates `/etc/agent-quota-gateway/aqg.env` (`0600 root:root`) from a
  template **only if it does not already exist** — your secrets are never
  overwritten on upgrade,
- `daemon-reload` and enables the service,
- on an upgrade, reloads or restarts it (see **Upgrading** below). **A first
  install is not started**: the environment is read only on the first start, so
  `aqg.env` has to be filled in before it (issue #422).

On a fresh install the env file is a template. Fill it in, then start the
service:

```bash
sudo nano /etc/agent-quota-gateway/aqg.env   # set SHARED_LISTEN_ADDR + pools
sudo systemctl start agent-quota-gateway
```

The service also boots with the template unfilled: it starts with zero pools,
logs a WARNING, and pools are then added via `POST /_gateway/pool` or the UI
(issue #298).

See [`deploy/aqg.env.example`](deploy/aqg.env.example) for the full
template. `SHARED_LISTEN_ADDR` should be the host's overlay/LAN IP (e.g.
its Tailscale IP, via `tailscale ip -4`); omit it to run loopback-only
instead. The installer fills it in when the host has a Tailscale IP and
otherwise leaves it commented out.

<a id="aqgenv-is-ignored"></a>
**`aqg.env` is ignored?** The service was started before the file was filled
in, so `aqg.json` already exists and is the only config read. Clients get 403
`unknown backend selector`, or the service keeps failing to bind an old
`SHARED_LISTEN_ADDR`. If it is running, you can add the pools through the UI/API.
Otherwise fix `aqg.env` and re-seed from it. This discards every change made
through the UI/API:

```bash
sudo systemctl stop agent-quota-gateway
sudo rm /var/lib/agent-quota-gateway/aqg.json
sudo systemctl start agent-quota-gateway
```

> This file is a systemd `EnvironmentFile`, **not** a shell script. Use
> bare `KEY=value` lines — **no `export` prefix** (systemd ignores
> `export …` lines *and* logs their values to the journal as "invalid
> assignment", leaking secrets in plaintext). Give the service its own
> file with only its variables; do not point the unit at a general
> secrets dump.

**Upgrading** is the same command — `scripts/deploy.sh <host>` again. It
rebuilds, re-ships, and moves the service to the new binary; the env file is
left untouched (and is not recreated if you removed it after the first start).

- **It reloads**, which gives open streams 10 minutes to finish, when the
  service is running and the installed unit is identical to the new one and has
  `ExecReload`. It then waits up to 35 s for the new process to take over. If that does not happen, the
  script exits non-zero and does not restart: the old version is still serving.
  The new binary is on disk by then, so the next restart will start it.
- **It restarts** in every other case: the unit has changed, or the service is
  not running. The first upgrade onto a unit with `ExecReload` is therefore a
  restart.

`systemctl restart` still cuts every stream that needs more than 30 s to
finish. Confirm what is running:

```bash
ssh <host> agent-quota-gateway -version
ssh <host> journalctl -u agent-quota-gateway -f
```

#### Upgrading without cutting streams (SIGHUP)

A restart gives open requests 30 s and refuses new connections meanwhile.
SIGHUP avoids both (issue #431): the running process starts the binary now on
disk, hands it the listening socket, and finishes its own open requests for up
to 10 minutes. The shipped unit sends it on `systemctl reload`. A unit of your
own needs `NotifyAccess=main`, `ExecReload=/bin/kill -HUP $MAINPID` and, if
`RestrictAddressFamilies` is set, `AF_UNIX` in that list. Restart once after
installing such a unit: a process started without it is ended by the signal. To
upgrade by hand from then on:

```bash
sudo install -m 0755 agent-quota-gateway /usr/local/bin/
sudo systemctl reload agent-quota-gateway
```

`systemctl reload` returns before the handoff ends. It is done once
`systemctl show -p MainPID agent-quota-gateway` prints a new PID.

- **During the handoff** (normally well under a second), a non-GET
  `/_gateway/*` request gets `503` with `Retry-After: 1`. Changes acknowledged
  before it are saved first, and the new process loads them.
- **If the new process exits or is not ready within 30 s**, the old one logs
  `handoff failed, still serving` with the reason and carries on. The same
  happens if `aqg.json` is missing or invalid, or a change cannot be saved. A
  version without this feature also fails this way, so downgrade to one with a
  restart.
- **If the new process ends while the old one is finishing**, even by a `kill`
  that it obeys cleanly, the old one exits 1 at once so that systemd restarts
  the service. Until then nothing would accept connections. Stopping the
  service, or a second upgrade, does not trigger this.
- `aqg.json` is read again, so edits made by hand take effect. The environment
  is not: the new process inherits the old one's. Restart after changing
  `aqg.env` or the unit.
- The binary is looked up once, at startup, with symlinks followed. Replace the
  file itself; pointing a symlink at another version has no effect.
- The same things are lost as on a restart: runtime changes in env-only mode,
  the `/_gateway/activity` window, and upgraded (WebSocket) connections, which
  are not waited for. Quota observations the old process makes after the
  handoff are lost too; the new one learns them from its next response.
- Without `$NOTIFY_SOCKET`, which systemd sets because of `NotifyAccess`,
  SIGHUP ends the process as usual. A gateway started in a terminal therefore
  still exits when the terminal closes.

The binary accepts only `-version`, `-config <path>`, and `-h`/`-help`
(single or double dash). Any other argument, including a bare word like
`version`, exits 2 with usage before binding a port (issue #358).

The unit runs under `DynamicUser=yes` with a strict hardening profile
(`ProtectSystem=strict`, `ProtectHome`, `PrivateTmp`, no new privileges,
IP and Unix sockets only). The env file is read by the systemd manager and the
values are injected into the process, so the ephemeral service account
never reads the credential file directly. `Restart=always` covers the boot
race where the Tailscale interface IP is not assigned yet — the bind
retries until `tailscaled` brings it up.

## Releasing

Release tags are created automatically from conventional commits: every push
to `main` runs `scripts/release-tag`, which takes the latest `v*` tag, classifies
`HEAD`'s subject via `lib/release.sh`, computes the next version, tags it, and
generates the changelog (`CHANGELOG.md`) from the inter-tag log range.

Version arithmetic follows a feature-count rule (`lib/release.sh`):

- a `feat` commit bumps **minor** and resets **patch**;
- anything else bumps **patch** only.

`major * 100 + minor` is the cumulative feature count, so the 100th feature
bump carries into the major: `v0.99.x` → `v1.0.0`, `v1.99.x` → `v2.0.0`.
**Major is a mechanical counter, not a breaking-change declaration** — `feat!`
and `BREAKING CHANGE:` take no special path, and the feature count never
distinguishes them from a plain `feat`.

Existing tags are never rewritten: legacy `vX.Y.Z-beta` tags are still
recognized as history inputs (so numbering continues unbroken), while all new
tags are bare `vX.Y.Z`. Manual version steps are not part of the workflow —
`git push` to `main` produces the tag and changelog automatically.

If a publish job is rerun after a partial release, it skips package versions
that are already published on npm so the remaining packages can finish.

### Release channels

Each merge is built and published once. The npm dist-tag decides who gets it:

| Channel | Install | Moves |
| --- | --- | --- |
| `beta` | `npm i -g @shukelabs/agent-quota-gateway@beta` | on every merge |
| `latest` | `npm i -g @shukelabs/agent-quota-gateway` | at most once a day, at 14:00 UTC |

The daily run of `.github/workflows/release.yml` points `latest` at the newest
version that npm serves for every package. It never moves `latest` backwards,
and it never tags, builds or publishes.

To promote at another time, dispatch the same workflow. Without a version it
follows the daily rule; with one it promotes exactly that version, older ones
included:

```bash
gh workflow run release.yml -f version=<version>
```

Moving `latest` back holds only until the next daily run, which promotes the
newest complete version again. Merge the fix before then.

The channels are off until the repository variable `RELEASE_CHANNELS` is
`true`. Until then every merge moves `latest` and the daily run is skipped. To
turn them on:

1. On npmjs.com, tick "Allow npm dist-tag" on the trusted publisher of
   `@shukelabs/agent-quota-gateway`. Without it `latest` would stop moving.
2. Dispatch a promotion of a complete version that is not `latest`, to prove the
   permission. If it was an older one, dispatch again without a version.
3. Run `gh variable set RELEASE_CHANNELS --body true`.

## Quota snapshots

The gateway watches the `anthropic-ratelimit-unified-*` and
`anthropic-organization-id` response headers on every forwarded request
and keeps the latest snapshot per backend key (the member nick) in an
in-process cache. Reads go through a small loopback endpoint, keyed by
pool:

```bash
curl http://127.0.0.1:8080/_gateway/quota?backend=auto
```

The unified scheme is what subscription / OAuth (Claude Code) tokens
report: usage against rolling 5-hour and 7-day windows, expressed as a
utilization fraction (`0`..`1`) plus an allow/reject status. This is the
quota the gateway exists to meter. The legacy
`anthropic-ratelimit-requests-*` / `-tokens-*` headers — per-minute
RPM/TPM throttles, not a depletable budget — are intentionally **not**
captured.

Response shape (all unified fields are optional — omitted when the
upstream response did not carry the corresponding header):

```json
{
  "backend": "a",
  "unified_status": "allowed",
  "unified_reset": "2026-06-13T13:30:00Z",
  "unified_representative_claim": "five_hour",
  "unified_5h_status": "allowed",
  "unified_5h_utilization": 0.25,
  "unified_5h_reset": "2026-06-13T13:30:00Z",
  "unified_7d_status": "allowed",
  "unified_7d_utilization": 0.07,
  "unified_7d_reset": "2026-06-14T15:20:00Z",
  "unified_fallback_percentage": 0.5,
  "unified_overage_status": "rejected",
  "unified_overage_disabled_reason": "org_level_disabled",
  "org_id": "org_abc123",
  "as_of": "2026-06-13T13:42:11.038Z"
}
```

`as_of` is the gateway-side time the snapshot was recorded; the `*_reset`
fields are absolute upstream timestamps (decoded from Unix-seconds headers
into RFC 3339). A utilization of `0` means a window is untouched (full
quota); a missing utilization field means the last response did not
advertise that window.

Two more fields appear only on a seat with a
[model-scoped limit](#model-scoped-limits):

```json
{
  "unified_scoped": {
    "7d_oi": { "status": "rejected", "utilization": 1, "reset": "2026-06-18T09:00:00Z" }
  },
  "model_parks": { "fable": "2026-06-18T09:00:00Z" }
}
```

`unified_scoped` holds the `5h_*` and `7d_*` windows the upstream reports, under
the name used in the header. If the rejection carried no such header, its claim
is the name. `model_parks` maps each model family the seat is out for to the end
of its park. Elapsed entries are dropped.

`org_id` is the Anthropic organization that owns the account behind the
snapshot, copied verbatim from the `anthropic-organization-id` response
header on the request that drove it. It follows the same presence
semantics as the unified fields — present only when the upstream returned
the header on the most recent response, omitted otherwise — so a consumer
can surface which organization a pool member is using, which matters when a
pool mixes accounts from different orgs.

### Snapshot keying

Snapshots are filed under the member nick alone (not `pool/nick`) — one
account shared across multiple pools has a single exhaustion record read by
every pool that selects it (see `QuotaKey()` in `internal/backend` and the
invariant at the top of this file). The read endpoint takes a **pool** name:
it returns the pool's active member with an `active_backend` field naming
the member (see [Reading a pool's quota](#reading-a-pools-quota)).

`GET /_gateway/quota?backend=<pool>` always returns `200`; if no traffic
has flowed (or the pool is unknown), the body carries no `unified_*`
fields. Use the presence of a `unified_*` field to decide whether quota
data is actually available. The endpoint takes no credential — it is a
local read-only view, gated by the loopback boundary like
`/_gateway/health`.

### Freshness model

For Anthropic and other header-reporting backends, snapshots only update
when real traffic flows. The gateway issues no synthetic quota-refresh
requests against the Messages API — if no client has hit the pool recently,
the snapshot is stale by exactly that gap. A request-level auth failure may
trigger the separate bounded, status-only credential check; it does not
update quota state or affect routing unless it confirms the rejection.
Codex weekly resets use the separate hello described below.

Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark backends are kept fresh
independently of traffic by the background poller (see
[Proprietary quota polling](#proprietary-quota-polling)).

### Codex weekly-reset hello

For each enabled, present member whose base URL resolves to `chatgpt.com`,
the background loop sends a hello when its stored weekly (`Unified7dReset`)
reset has passed and the snapshot's `AsOf` predates that reset. It checks at
known reset times and on a 10-minute idle fallback cadence. Pool names do not
control eligibility; the backend host does. Five-hour resets never trigger a
hello.

The request is one `POST <member upstream>/responses` with the fixed body
`{"model":"gpt-6-luna","input":[{"role":"user","content":"hi"}],"stream":true,"store":false}`,
the member's credential, and a 30-second deadline. Upstream answers `400`
without quota headers once that model is retired. A `(QuotaKey(), reset)` pair is attempted once per
process, including after a failed request; two pools sharing an account
coalesce to one request. A restart may make one additional attempt for the
current reset. On success, returned `x-codex-*` quota headers merge into the
shared account snapshot. Only the pool that supplied the hello is marked
locally; the quota itself remains shared across pools by account key. An
empty 2xx does not advance snapshot freshness. The hello never changes
sticky routing or exhaustion state, and client request and response bodies
remain opaque.

### Consumer contract

The JSON shape returned by `/_gateway/quota` is the producer-side contract
consumed by [`shukebeta/my-ai-team#588`](https://github.com/shukebeta/my-ai-team/issues/588).
The gateway publishes whatever fields the upstream response carried and
omits the rest; consumers adapt to the shape they observe rather than rely
on a frozen schema:

- Field presence is signal, not noise. Treat missing fields as "not
  advertised on the last response" rather than "zero" — an explicit `0`
  utilization is full quota, the opposite of absent.
- The endpoint returns `200` for known and unknown pools; the caller
  decides whether the snapshot is meaningful by inspecting the body.
- The gateway ships no compatibility shims. Renames, unit conversions, or
  derived values live in the consumer.

### Proprietary quota polling

Z.ai / ZhipuAI, MiniMaxi, and Volcengine Ark never return
`anthropic-ratelimit-unified-*` headers, so their store entries would stay
permanently empty under the passive header model. Each exposes a proprietary
quota endpoint instead, so a background poller refreshes them on a fixed
cadence and writes the result into the same per-member store the header path
uses. The `/_gateway/quota?backend=<pool>` response shape is identical — a
consumer cannot tell a polled snapshot from a header-derived one.

How it behaves:

- **In-use members only.** Every 2 minutes the poller reads each pool's sticky
  member and, at concurrency above `1`, every other enabled member with a
  worker assignment less than an hour idle, each once per pool. Idle and
  disabled members are not polled. An untracked member (e.g. Anthropic) is
  skipped without affecting the pool's others, so polling naturally tracks
  where traffic is going.
- **Liveness follows the sticky member.** The pool's `poller` block and the
  z.ai throttle absorb depend on the sticky member's poll alone. Another
  member's poll updates only that member's snapshot; its failure is logged with
  the member nick.
- **Detection by base URL.** A backend is polled when its base URL contains
  `api.z.ai`, `open.bigmodel.cn`, `minimaxi.com`, or `volces.com`. Anything
  else (Anthropic, other vendors) is left to the header path.
- **Per-provider auth and mapping.** Z.ai / Zhipu authenticate with the raw
  credential on `Authorization` and report *used* percentages; MiniMaxi
  authenticates with `Authorization: Bearer` and reports *remaining*
  percentages, which the poller inverts to utilization. Volcengine Ark
  authenticates with HMAC-SHA256 IAM signing (`VOLC_ACCESSKEY` /
  `VOLC_SECRETKEY`) via POST to `GetCodingPlanUsage` and reports *used*
  percentages; its `session` window maps to 5h and `weekly` to 7d (reset
  timestamps are epoch seconds, not milliseconds). All three map onto the
  unified 5h / 7d utilization and reset fields.
- **The long window is provider-aware — row detail, not the headers.** The
  members table keeps fixed `7/30D` / `7/30D reset` headers so a mixed pool
  does not relabel itself when the active member changes. A live Z.ai / Zhipu
  row labels its long-window value as **monthly tools** and its accessible
  detail names Web Search, Web Reader, and Zread; the adjacent reset is
  identified as the monthly tools reset. This is a tool budget, not monthly
  chat capacity. Anthropic, MiniMaxi, and Volcengine Ark rows have no tools
  label: their long window remains the weekly chat quota. The snapshot's
  `unified_7d_*` fields are still the right data shape. Lead-routing's
  elapsed-fraction divides by the matching **length** (~30 days for
  Z.AI/Zhipu, 7 days otherwise; issue #140), so the long-window lead reflects
  the monthly schedule rather than collapsing to raw utilization. Any Z.AI
  response that contains only one of `TOKENS_LIMIT` / `TIME_LIMIT` still
  produces a usable snapshot, so an exhausted 5h window no longer hides the
  monthly reset from the operator.
- **Failure is silent and non-destructive.** A network error, non-`200`, or
  unparseable body is logged and skipped; the last good snapshot survives.
  For Volcengine, absent `VOLC_ACCESSKEY` or `VOLC_SECRETKEY` is treated the
  same as a network error — the poll is skipped and the prior snapshot is
  preserved.
- **Startup.** The poller runs one pass immediately at startup, so a tracked
  pool's snapshot is populated well within the first 2-minute interval —
  without any client request. It shares the process shutdown signal and
  stops when the gateway does.

The background upstream requests are the poller's reads and the Codex weekly
hello; see [Security model](#security-model).

### Recovery probing for parked members

A poller-tracked backend that hits a transient-overload 429 (z.ai /
MiniMaxi / Ark servers are frequently overloaded, not actually quota-exhausted)
gets parked for the conservative 5h fallback because the 429 carries no
reset header. The poller reads only in-use members, so once traffic moves off
a parked member its store entry is stale — it does not reflect the upstream's
recovery. Without operator action (`POST /_gateway/clear`), the member would
stay parked for the full 5h.

Two complementary mechanisms shorten that wait, split by whether the parked
member's store entry is **fresh** or **stale**:

**Store-driven reconciliation (fresh entry).** When the parked member is
still being polled — the sole selectable member of its pool, or otherwise
still the sticky one or one a live worker is recorded on — its store entry
stays current.
The gateway reconciles the live `429` park against that entry at read time
(in the single live-park ∪ store union both routing and the pool UI consult):
once a **fresh** snapshot (`as_of` within ~5 minutes) shows no blocking
window, the live park is treated as stale and the member becomes selectable
immediately, without waiting for the `429`'s own (possibly overshooting)
reset. This is the fix for a backend whose `429` reset runs past its real
quota window (issue #145: Z.ai's `unified-reset` ~2h52m past its dashboard
5h reset). The freshness gate is load-bearing — an empty or frozen snapshot
never un-parks a member; it falls back to wall-clock aging (below) or the
recovery probe. The reconcile is non-destructive and self-correcting: if a
forwarded request still genuinely `429`s, its blocking headers refresh the
store and the member re-parks.

**Recovery probe (stale entry).** When every member of a pool is parked
(all-exhausted on the proxy path), the gateway re-probes each parked
poller-tracked member through the same proprietary quota endpoint the
poller uses (cheap, non-billable, returns utilization + precise reset). A
member whose probe no longer satisfies the freshness/exhaustion predicate
is unparked, except that an Ark member parked for a rejected credential stays
parked, because Ark's quota query does not use the member's key. The request
is then routed to the unparked member (response rewritten to 503 — the normal
switch shape) instead of being forwarded as the upstream 429. Anthropic is intentionally not quota-probed here — its 429s
already carry precise resets and organic traffic refreshes the store. The
separate request-path credential check runs only after a client-facing
`401`/`403`.

Probes are rate-limited (≤ 1 per parked member per 30s) and coalesce
across concurrent all-exhausted requests so a stalled upstream does not
block the proxy path or trigger probe storms. The flush-on-unpark goes
through the persister, so a restart cannot resurrect a stale park the
recovery probe has cleared.

**Background recovery of parked non-active members.** A pool whose parked
nick is no longer the active sticky backend — because a healthy sibling
(possibly added after the park) has taken over — falls outside both the
all-exhausted probe above and preempt-back when the parked member ranks below
the active one. For that shape the gateway runs a
bounded-cadence background loop that re-checks every parked non-active
probe-eligible member (issue #242):

- **Scope.** Any pool, any parked member whose base URL matches a
  registered proprietary provider (z.ai / MiniMaxi / Ark). The active
  sticky member is skipped — probing it would duplicate the request-path
  all-exhausted recovery and race its in-flight bookkeeping. Anthropic is
  skipped because its `429`s carry precise resets and organic traffic refresh
  the store; the request-path credential check is a separate auth-failure
  safeguard, not this quota-recovery loop.
- **Cadence.** The loop ticks every 5 minutes, matching the preemptor's
  idle fallback interval. The per-member `30s` probe cooldown still
  bounds concurrent overlaps with request-path probes (the two paths
  share one cooldown / coalescing window).
- **Effect on the active member.** None. The loop only clears the live
  park via the same decision as the request-path probe (`snapRejects`
  shared, freshness predicate shared). It never moves the sticky
  pointer — the healthy active member is left alone, matching the
  "without force-switching away from the current healthy active nick"
  requirement. The recovered member rejoins rotation on the next
  selection event.
- **Safety guards.** Identical to the request-path probe: failed probe
  (network error, non-`200`, no provider match) leaves the park intact;
  a probe whose snapshot still satisfies `snapRejects` leaves the park
  intact; an Ark credential-rejection park is never cleared by a quota probe; a
  frozen / stale store entry never produces a decision (the
  store-driven reconciliation path above is what covers that case).
- **No-op when healthy.** A pool with no parked non-active member
  performs zero upstream probes per tick — the "healthy pool pays no
  extra probe traffic" property is load-bearing and tested.
- **Store display.** The recovery probe does not `Merge` the recovered
  snapshot into the store (matching the existing `tryRecoverParked`
  contract); a recovered member's `/_gateway/pool` snapshot cell may
  briefly show the previously-frozen data until organic traffic
  refreshes the store. The recovery decision and the displayed
  snapshot are independent signals — the cell is informational, the
  pool's eligibility is what the routing path uses.

## Why a thin proxy

The proxy is the trust boundary — it owns the credentials and resolves a
pool name to a member per request, and its logs are safe to share with any
local tool. For most backends, quota observation piggy-backs on client
responses, so rate-limit headers are captured with no extra upstream load.
The exception is the separate Codex weekly-reset hello: after a stored
weekly reset expires, its background path sends the fixed `/responses`
prompt described in [Freshness model](#codex-weekly-reset-hello).

## License

`agent-quota-gateway` is **source-available** under the
[Business Source License 1.1](LICENSE) (BSL 1.1), copyright SHUKE LABS LTD.

You may read, modify, and run it — including in production — with one
carve-out: you may not offer the gateway (or a substantially similar work) to
third parties as a hosted or managed commercial service that competes with a
paid SHUKE LABS offering. Running your own instance for your own workloads,
at home or at work, is exactly the use it is built for and is permitted.

Each released version converts to the [Apache License 2.0](https://www.apache.org/licenses/LICENSE-2.0)
four years after its release date. See [`LICENSE`](LICENSE) for the
authoritative terms.
