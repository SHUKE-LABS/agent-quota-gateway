package backend

import (
	"math"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
)

// PoolRouter picks the backend an inbound request resolves to. The
// gateway fronts every pool with auto-rotation, so a request names a
// pool and the router returns that pool's current sticky backend.
//
// The interface is kept here so the resolver middleware can call it
// without the backend package importing the auto package (which itself
// depends on this one). The concrete implementation lives in
// internal/auto.
type PoolRouter interface {
	// Route returns the backend to serve a request for the named pool.
	// ok is false when the pool name is unknown (the middleware fails
	// closed with 403). When exhausted is true the whole pool is
	// rate-limited and the caller must emit 503 with the given
	// Retry-After (the wait until the soonest member resets); b is then
	// the soonest-resetting member the client's post-wait retry lands on.
	Route(pool string) (b Backend, retryAfter time.Duration, ok, exhausted bool)
}

// WorkerPoolRouter is implemented by routers that support per-worker
// affinity. It is separate from PoolRouter so existing routers and callers
// retain the no-namespace global-sticky contract.
type WorkerPoolRouter interface {
	RouteWorker(pool, workerNickname string) (b Backend, retryAfter time.Duration, ok, exhausted bool)
}

// ModelPoolRouter is implemented by routers that can avoid a seat which is out
// for the request's model family only (issue #435). For POST /v1/messages the
// middleware calls RouteModel instead of Route or RouteWorker. worker is "" for
// a request without a worker namespace.
//
// family reads the request body on its first call and returns "" when the
// family is unknown. The router calls it only when the answer can matter: never
// for an unknown pool, so a rejected selector's body is discarded unseen.
type ModelPoolRouter interface {
	RouteModel(pool, worker string, family func() string) (b Backend, retryAfter time.Duration, ok, exhausted bool)
}

const (
	workerNamespaceRoot   = "/_aqg/w"
	workerNamespacePrefix = workerNamespaceRoot + "/"
	maxWorkerNicknameSize = 128
)

// WorkerNamespaceMiddleware parses and strips /_aqg/w/<worker>/ before the
// ServeMux and request loggers see the path. It preserves the escaped API path
// suffix and RawQuery exactly; the worker name remains routing context only.
func WorkerNamespaceMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		path := r.URL.Path
		reserved := path == workerNamespaceRoot || strings.HasPrefix(path, workerNamespacePrefix)
		if !reserved {
			next.ServeHTTP(w, r)
			return
		}

		escapedPath := r.URL.EscapedPath()
		if !strings.HasPrefix(escapedPath, workerNamespacePrefix) {
			writeInvalidWorkerNamespace(w, r)
			return
		}
		rawWorker, rawSuffix, found := strings.Cut(escapedPath[len(workerNamespacePrefix):], "/")
		if !found {
			writeInvalidWorkerNamespace(w, r)
			return
		}
		worker, err := url.PathUnescape(rawWorker)
		if err != nil || !IsValidWorkerNickname(worker) {
			writeInvalidWorkerNamespace(w, r)
			return
		}
		rawAPIPath := "/" + rawSuffix
		apiPath, err := url.PathUnescape(rawAPIPath)
		if err != nil {
			writeInvalidWorkerNamespace(w, r)
			return
		}
		// EscapedPath uses RawPath only when it is a valid encoding of Path.
		// Check that representation before preserving its suffix through the
		// path rewrite.
		decodedPath, err := url.PathUnescape(escapedPath)
		if err != nil || decodedPath != path {
			writeInvalidWorkerNamespace(w, r)
			return
		}

		r.URL.Path = apiPath
		r.URL.RawPath = rawAPIPath
		next.ServeHTTP(w, r.WithContext(WithWorkerNickname(r.Context(), worker)))
	})
}

// IsValidWorkerNickname validates the opaque worker identity carried in the
// URL segment and persisted as routing observation. Encoded separators,
// traversal segments, control characters, nested escapes that form path
// separators or traversal segments, and oversized names are rejected.
func IsValidWorkerNickname(worker string) bool {
	if worker == "" || len(worker) > maxWorkerNicknameSize || !utf8.ValidString(worker) {
		return false
	}
	if worker == "." || worker == ".." || strings.ContainsAny(worker, "/\\") {
		return false
	}
	for _, r := range worker {
		if unicode.IsControl(r) {
			return false
		}
	}
	// Inspect repeated URL decoding only for traversal or separators. A
	// literal percent remains a valid opaque nickname, while double-encoded
	// forms such as %252F and %252e%252e cannot hide path syntax.
	nested := worker
	for i := 0; i < maxWorkerNicknameSize && strings.Contains(nested, "%"); i++ {
		decoded, err := url.PathUnescape(nested)
		if err != nil || decoded == nested {
			break
		}
		if !utf8.ValidString(decoded) || decoded == "." || decoded == ".." || strings.ContainsAny(decoded, "/\\") {
			return false
		}
		for _, r := range decoded {
			if unicode.IsControl(r) {
				return false
			}
		}
		nested = decoded
	}
	return true
}

func writeInvalidWorkerNamespace(w http.ResponseWriter, r *http.Request) {
	drainBody(w, r, maxInspectedBody, drainTimeout)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusBadRequest)
	_, _ = w.Write([]byte(`{"error":"invalid worker namespace"}`))
}

// Middleware resolves the inbound selector to a backend and stores it on
// the request context for the proxy director and quota observer. It
// wraps only the proxy handler — the gateway's own /_gateway endpoints
// take no selector.
//
// The selector arrives as the Authorization bearer token: Claude Code
// puts ANTHROPIC_AUTH_TOKEN there, and here that value is a local *pool
// name*, not a credential. The router auto-rotates within that pool. An
// unknown pool fails closed with 403 and never reaches the upstream; an
// exhausted pool returns a 503 with a precise Retry-After. The
// selector value is deliberately never logged or echoed — a
// misconfigured client could have put a real token there, and we must
// not leak it.
func Middleware(router PoolRouter, next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Normalize the selector here so the router does a direct lookup
		// against the (already normalized) pool names: the client may send
		// any case, and ANTHROPIC_AUTH_TOKEN=AUTO must match pool "auto".
		selector := normalizeName(bearerToken(r.Header.Get("Authorization")))

		worker, hasWorker := WorkerNicknameFromContext(r.Context())
		modelRouter, inspect := router.(ModelPoolRouter)
		inspect = inspect && isMessagesRequest(r) && (!hasWorker || worker != "")
		family := sync.OnceValue(func() string { return requestModelFamily(r, maxInspectedBody) })
		routedFamily := ""
		route := func(pool string) (Backend, time.Duration, bool, bool) {
			if inspect {
				return modelRouter.RouteModel(pool, worker, func() string {
					routedFamily = family()
					return routedFamily
				})
			}
			if !hasWorker {
				return router.Route(pool)
			}
			workerRouter, ok := router.(WorkerPoolRouter)
			if !ok {
				return Backend{}, 0, false, false
			}
			return workerRouter.RouteWorker(pool, worker)
		}

		b, retryAfter, ok, exhausted := route(selector)
		if !ok {
			// Fallback: some clients (e.g. pi.dev with api:"anthropic-messages")
			// send the pool name via X-Api-Key rather than as a Bearer token.
			// If the Bearer lookup failed and there is an X-Api-Key value that
			// names a known pool, use it. A real API key that doesn't match any
			// pool still fails closed — this is a named-pool check, not a
			// passthrough.
			if xKey := normalizeName(r.Header.Get("X-Api-Key")); xKey != "" {
				b, retryAfter, ok, exhausted = route(xKey)
			}
		}
		if !ok {
			writeForbidden(w, r)
			return
		}
		// Request named a valid pool: flip the reached-pool marker so the
		// outer activity.Middleware records it (issue #230). Set here, above
		// the exhausted branch, so an exhausted-pool 503 is recorded too — a
		// valid pool that is dry is genuine endpoint/pool-health signal;
		// only the unknown-selector 403 returned above stays unmarked and
		// dropped from the activity series.
		MarkReachedPool(r.Context())
		if exhausted {
			// Whole pool is rate-limited; there is nothing to switch to.
			// Emit 503 (not 429) with the precise wait until the soonest
			// member resets: a 429 surfaces to Claude Code as a hard
			// rate-limit error that ends the turn, whereas a 503 is a
			// transient signal it retries — so the agent auto-resumes once
			// the advertised window elapses (issue #203).
			writeRateLimited(w, r, retryAfter)
			return
		}
		ctx := WithBackend(r.Context(), b)
		ctx = WithInboundRequest(ctx, r.Method, r.URL.Path)
		if routedFamily != "" {
			ctx = WithModelFamily(ctx, routedFamily)
		}
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

// bearerToken extracts the token from an "Authorization: Bearer <tok>"
// header value. The scheme is matched case-insensitively per RFC 7235.
// A header without the bearer scheme yields "", which Route rejects.
func bearerToken(authHeader string) string {
	const scheme = "bearer "
	if len(authHeader) < len(scheme) || !strings.EqualFold(authHeader[:len(scheme)], scheme) {
		return ""
	}
	return strings.TrimSpace(authHeader[len(scheme):])
}

// writeForbidden emits the fail-closed response. The body is generic on
// purpose: it names neither the rejected selector nor the set of valid
// pools, so nothing about the gateway's configuration leaks to a client
// that guessed wrong.
func writeForbidden(w http.ResponseWriter, r *http.Request) {
	drainBody(w, r, maxInspectedBody, drainTimeout)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusForbidden)
	_, _ = w.Write([]byte(`{"error":"unknown backend selector"}`))
}

// writeRateLimited emits the 503 returned when every member of a pool is
// exhausted. It is a 503, not a 429, deliberately: a 429 ends the Claude
// Code turn as a hard rate-limit error, whereas a 503 is transient and
// retried, so the agent auto-resumes once the window resets (issue #203).
// Retry-After carries the precise wait until the soonest member resets
// (ceiled to whole seconds, floored at 1 so a client never busy-loops on
// a zero/negative hint). The body is generic and leaks no nick.
func writeRateLimited(w http.ResponseWriter, r *http.Request, retryAfter time.Duration) {
	drainBody(w, r, maxInspectedBody, drainTimeout)
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Retry-After", strconv.Itoa(retryAfterSeconds(retryAfter)))
	w.WriteHeader(http.StatusServiceUnavailable)
	_, _ = w.Write([]byte(`{"error":"all backends rate-limited"}`))
}

// retryAfterSeconds converts a duration into the whole-second value an
// HTTP Retry-After header carries: ceiled (so we never advertise a wait
// shorter than reality) and floored at 1 (a client must wait at least a
// tick rather than retry instantly).
func retryAfterSeconds(d time.Duration) int {
	secs := int(math.Ceil(d.Seconds()))
	if secs < 1 {
		secs = 1
	}
	return secs
}
