package backend

import (
	"io"
	"net/http"
	"strings"
	"time"
)

// drainTimeout bounds how long an early answer waits for the client to finish
// uploading. It is shorter than the 30 s SIGTERM grace, so a stalled upload
// cannot use that up, and still lets 32 MB through at about 13 Mbit/s.
const drainTimeout = 20 * time.Second

// drainBody reads and discards the request body so that a client which reads
// the response only after its last write gets to see it (issue #442). Every
// answer the gateway gives before anything has read the body calls it first.
//
// Without it, net/http closes the connection after the reply when 256 KiB or
// more of the body is unread. The client is still writing, fails with a broken
// pipe, and never learns the status: a 503 with its Retry-After turns into a
// transport error that uses up the client's retries.
//
// It reads at most limit bytes and for at most timeout, and keeps nothing. The
// caller answers either way, so a read error is not reported.
func drainBody(w http.ResponseWriter, r *http.Request, limit int64, timeout time.Duration) {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 {
		return
	}
	// This client waits for permission to upload. Reading would grant it (the
	// server sends 100 Continue on the first read) for a body nobody wants.
	if expectsContinue(r) {
		return
	}
	// The deadline is absolute, so a client that trickles bytes cannot extend
	// it. Without one the read could block forever, so do not start it.
	//
	// The deadline is deliberately left in place. net/http clears it once the
	// body reaches EOF. Before that, net/http itself reads up to 256 KiB more
	// when the reply is written, and with no deadline a stalled client would
	// block that read instead of this one.
	if http.NewResponseController(w).SetReadDeadline(time.Now().Add(timeout)) != nil {
		return
	}
	_, _ = io.CopyN(io.Discard, r.Body, limit)
}

func expectsContinue(r *http.Request) bool {
	for _, v := range r.Header.Values("Expect") {
		if strings.EqualFold(strings.TrimSpace(v), "100-continue") {
			return true
		}
	}
	return false
}
