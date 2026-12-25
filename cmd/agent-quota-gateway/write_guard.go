package main

import (
	"encoding/json"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"

	"github.com/shukebeta/agent-quota-gateway/internal/config"
)

// writeAllowMiddleware enforces SHARED_WRITE_ALLOW (issue #349): a
// non-GET/HEAD request under /_gateway from a peer outside the allowlist
// (loopback always passes) gets 403 before it reaches a handler, so pool
// state is never touched. GETs and every proxy path pass untouched — fleet
// clients on the same port still need /v1/*, /_aqg/w/<nick>/*, and
// GET /_gateway/quota, which is why a port-level network ACL cannot do this.
//
// The peer is the TCP RemoteAddr, never X-Forwarded-For / Forwarded: the
// gateway sits behind no proxy, so any such header is client-controlled and
// would let any tailnet node claim an allowed address.
//
// It must wrap the mux inside backend.WorkerNamespaceMiddleware: that
// middleware rewrites /_aqg/w/<nick>/_gateway/... to /_gateway/..., which
// the mux then serves as an admin route.
//
// A nil allowlist returns next unchanged — the pre-#349 behavior.
func writeAllowMiddleware(allow []netip.Prefix, next http.Handler) http.Handler {
	if len(allow) == 0 {
		return next
	}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isGatewayWrite(r) && !peerAllowed(allow, r.RemoteAddr) {
			refuseWrite(w, http.StatusForbidden, "this address may not change gateway state (SHARED_WRITE_ALLOW)")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// crossOriginMiddleware refuses a /_gateway write that a browser sent on
// behalf of another site (issue #405). The write handlers parse any body as
// JSON whatever its Content-Type, so a page on any site can send one as a
// "simple" request: no CORS preflight, and the write lands even though the
// page cannot read the answer. SHARED_WRITE_ALLOW cannot catch this, because
// the peer is the operator's own machine. Always on, in both listen modes.
//
// Like writeAllowMiddleware, it must sit inside
// backend.WorkerNamespaceMiddleware to see the rewritten path.
func crossOriginMiddleware(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if isGatewayWrite(r) && !sameOriginOrNonBrowser(r) {
			refuseWrite(w, http.StatusForbidden, "cross-origin requests may not change gateway state")
			return
		}
		next.ServeHTTP(w, r)
	})
}

// sameOriginOrNonBrowser follows Go 1.25's http.CrossOriginProtection, which
// the 1.24 toolchain does not have.
//
// Sec-Fetch-Site decides alone when present. Browsers send it only to
// trustworthy origins, which covers loopback but not plain HTTP to an overlay
// address, so in shared mode the Origin comparison is what protects writes.
// curl, the management CLI and scripts send neither header and pass.
//
// A header that is present but empty is refused, not treated as absent.
func sameOriginOrNonBrowser(r *http.Request) bool {
	if values := r.Header.Values("Sec-Fetch-Site"); len(values) > 0 {
		return values[0] == "same-origin" || values[0] == "none"
	}
	values := r.Header.Values("Origin")
	if len(values) == 0 {
		return true
	}
	// "null" (sandboxed frame, cross-origin redirect) parses without error to
	// an empty host; without the check it would match an empty Host header.
	origin, err := url.Parse(values[0])
	return err == nil && origin.Host != "" && origin.Host == r.Host
}

func isGatewayWrite(r *http.Request) bool {
	return r.Method != http.MethodGet && r.Method != http.MethodHead && isGatewayPath(r.URL.Path)
}

// refuseWrite answers status with the {"error"} body the UI banner and the
// management CLI read.
func refuseWrite(w http.ResponseWriter, status int, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]string{"error": msg})
}

func isGatewayPath(path string) bool {
	return path == "/_gateway" || strings.HasPrefix(path, "/_gateway/")
}

// peerAllowed fails closed on a RemoteAddr it cannot parse.
func peerAllowed(allow []netip.Prefix, remoteAddr string) bool {
	host, _, err := net.SplitHostPort(remoteAddr)
	if err != nil {
		return false
	}
	peer, err := netip.ParseAddr(host)
	if err != nil {
		return false
	}
	return config.MatchesWriteAllow(allow, peer)
}

// sharedWriteAllowSummary is the shared-mode startup line describing who may
// change gateway state, so an open admin surface is as loud as the bind.
func sharedWriteAllowSummary(allow []netip.Prefix) string {
	if len(allow) == 0 {
		return "/_gateway writes are open to every client that can reach this address; set SHARED_WRITE_ALLOW to restrict them"
	}
	entries := make([]string, 0, len(allow))
	for _, prefix := range allow {
		entries = append(entries, config.FormatWriteAllowEntry(prefix))
	}
	return "/_gateway writes restricted to loopback + " + strings.Join(entries, ", ")
}
