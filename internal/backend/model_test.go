package backend

import (
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestModelFamily(t *testing.T) {
	for model, want := range map[string]string{
		"claude-fable-5-1":           "fable",
		"claude-3-5-sonnet-20241022": "sonnet",
		"claude-opus-5-5":            "opus",
		"Claude-Opus-5-5":            "opus",
		"claude-2.1":                 "claude-2.1",
		"GLM-5.2":                    "glm-5.2",
		"vendor/model:free":          "vendor/model:free",
		"":                           "",
		"claude-opus 5":              "",
		"claude-opus-5\n":            "",
		"modèle":                     "",
		strings.Repeat("m", 64):      strings.Repeat("m", 64),
		strings.Repeat("m", 65):      "",
	} {
		if got := modelFamily(model); got != want {
			t.Errorf("modelFamily(%q) = %q, want %q", model, got, want)
		}
	}
}

// trackedBody records how far it was read and whether it was closed, and ends
// with err (io.EOF for a complete body).
type trackedBody struct {
	r      io.Reader
	err    error
	read   int
	closed bool
}

func (b *trackedBody) Read(p []byte) (int, error) {
	n, err := b.r.Read(p)
	b.read += n
	if err == io.EOF {
		err = b.err
	}
	return n, err
}

func (b *trackedBody) Close() error { b.closed = true; return nil }

func TestRequestModelFamily_replaysTheBody(t *testing.T) {
	const small = `{"model":"claude-fable-5-1"}`
	limit := int64(len(small))
	broken := errors.New("client went away")
	for _, tc := range []struct {
		name    string
		body    string
		chunked bool
		limit   int64
		err     error
		want    string
		unread  bool
	}{
		{name: "model first", body: `{"model":"claude-fable-5-1","messages":[{"role":"user"}]}`, limit: 1 << 20, want: "fable"},
		{name: "model last", body: `{"messages":[{"model":"claude-opus-5-5"}],"model":"claude-fable-5-1"}`, limit: 1 << 20, want: "fable"},
		{name: "chunked", body: small, chunked: true, limit: 1 << 20, want: "fable"},
		{name: "at the limit", body: small, limit: limit, want: "fable"},
		{name: "chunked at the limit", body: small, chunked: true, limit: limit, want: "fable"},
		{name: "one byte over", body: small + " ", limit: limit, unread: true},
		{name: "chunked one byte over", body: small + " ", chunked: true, limit: limit},
		{name: "chunked far over", body: small + strings.Repeat(" ", 4096), chunked: true, limit: limit},
		{name: "not JSON", body: `model=claude-fable-5-1`, limit: 1 << 20},
		{name: "truncated JSON", body: `{"model":"claude-fable-5-1"`, limit: 1 << 20},
		{name: "JSON array", body: `["claude-fable-5-1"]`, limit: 1 << 20},
		{name: "no model", body: `{"messages":[]}`, limit: 1 << 20},
		{name: "model not a string", body: `{"model":5}`, limit: 1 << 20},
		{name: "nested model only", body: `{"metadata":{"model":"claude-fable-5-1"}}`, limit: 1 << 20},
		{name: "read error", body: small, limit: 1 << 20, err: broken},
	} {
		t.Run(tc.name, func(t *testing.T) {
			end := tc.err
			if end == nil {
				end = io.EOF
			}
			body := &trackedBody{r: strings.NewReader(tc.body), err: end}
			r := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
			r.Body = body
			r.ContentLength = int64(len(tc.body))
			if tc.chunked {
				r.ContentLength = -1
			}
			length := r.ContentLength

			if got := requestModelFamily(r, tc.limit); got != tc.want {
				t.Errorf("family = %q, want %q", got, tc.want)
			}
			if tc.unread && body.read != 0 {
				t.Errorf("read %d bytes of a body declared over the limit", body.read)
			}
			if r.ContentLength != length {
				t.Errorf("ContentLength = %d, want %d", r.ContentLength, length)
			}
			got, err := io.ReadAll(r.Body)
			if string(got) != tc.body {
				t.Errorf("replayed %d bytes, want the original %d", len(got), len(tc.body))
			}
			if !errors.Is(err, tc.err) {
				t.Errorf("replay ended with %v, want %v", err, tc.err)
			}
			if body.closed {
				t.Error("the original body was closed before the replay was")
			}
			_ = r.Body.Close()
			if !body.closed {
				t.Error("closing the replay did not close the original body")
			}
		})
	}

	r := httptest.NewRequest(http.MethodPost, "/v1/messages", http.NoBody)
	if got := requestModelFamily(r, 1<<20); got != "" || r.Body != http.NoBody {
		t.Errorf("no body: family %q, body replaced: %v", got, r.Body != http.NoBody)
	}
}

// modelStubRouter knows one pool and asks for the family only when wantFamily.
type modelStubRouter struct {
	wantFamily bool
	calls      []string
}

func (s *modelStubRouter) Route(pool string) (Backend, time.Duration, bool, bool) {
	s.calls = append(s.calls, "Route "+pool)
	return Backend{Pool: pool, Nick: "a"}, 0, pool == "auto", false
}

func (s *modelStubRouter) RouteWorker(pool, worker string) (Backend, time.Duration, bool, bool) {
	s.calls = append(s.calls, "RouteWorker "+pool+" "+worker)
	return Backend{Pool: pool, Nick: "a"}, 0, pool == "auto", false
}

func (s *modelStubRouter) RouteModel(pool, worker string, family func() string) (Backend, time.Duration, bool, bool) {
	s.calls = append(s.calls, "RouteModel "+pool+" "+worker)
	if pool != "auto" {
		return Backend{}, 0, false, false
	}
	if s.wantFamily {
		family()
		family()
	}
	return Backend{Pool: pool, Nick: "a"}, 0, true, false
}

func TestMiddleware_modelRouting(t *testing.T) {
	for _, tc := range []struct {
		name, method, path string
		bearer, xKey       string
		worker             string
		wantFamily         bool
		calls              string
		status             int
		family             string
		wantRead           bool
	}{
		{name: "messages", bearer: "auto", wantFamily: true, calls: "RouteModel auto ", status: 200, family: "fable", wantRead: true},
		{name: "worker", bearer: "auto", worker: "w1", wantFamily: true, calls: "RouteModel auto w1", status: 200, family: "fable", wantRead: true},
		{name: "router does not ask", bearer: "auto", calls: "RouteModel auto ", status: 200},
		{name: "unknown selector", bearer: "nope", wantFamily: true, calls: "RouteModel nope ", status: 403},
		{name: "X-Api-Key fallback", bearer: "nope", xKey: "auto", wantFamily: true, calls: "RouteModel nope ,RouteModel auto ", status: 200, family: "fable", wantRead: true},
		{name: "count_tokens", path: "/v1/messages/count_tokens", bearer: "auto", wantFamily: true, calls: "Route auto", status: 200},
		{name: "responses worker", path: "/v1/responses", bearer: "auto", worker: "w1", wantFamily: true, calls: "RouteWorker auto w1", status: 200},
		{name: "GET", method: http.MethodGet, bearer: "auto", wantFamily: true, calls: "Route auto", status: 200},
	} {
		t.Run(tc.name, func(t *testing.T) {
			router := &modelStubRouter{wantFamily: tc.wantFamily}
			const payload = `{"messages":[],"model":"claude-fable-5-1"}`
			body := &trackedBody{r: strings.NewReader(payload), err: io.EOF}
			readBefore, family, forwarded := 0, "", ""
			h := Middleware(router, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				readBefore = body.read
				family = ModelFamilyFromContext(r.Context())
				b, _ := io.ReadAll(r.Body)
				forwarded = string(b)
			}))
			method, path := tc.method, tc.path
			if method == "" {
				method = http.MethodPost
			}
			if path == "" {
				path = "/v1/messages"
			}
			r := httptest.NewRequest(method, path, nil)
			r.Body, r.ContentLength = body, int64(len(payload))
			r.Header.Set("Authorization", "Bearer "+tc.bearer)
			r.Header.Set("X-Api-Key", tc.xKey)
			if tc.worker != "" {
				r = r.WithContext(WithWorkerNickname(r.Context(), tc.worker))
			}
			rec := httptest.NewRecorder()
			h.ServeHTTP(rec, r)

			if rec.Code != tc.status {
				t.Fatalf("status = %d, want %d", rec.Code, tc.status)
			}
			if got := strings.Join(router.calls, ","); got != tc.calls {
				t.Errorf("router calls = %q, want %q", got, tc.calls)
			}
			if family != tc.family {
				t.Errorf("family in context = %q, want %q", family, tc.family)
			}
			if tc.status != 200 {
				if body.read != 0 {
					t.Errorf("read %d bytes of a rejected request's body", body.read)
				}
				return
			}
			if (readBefore > 0) != tc.wantRead {
				t.Errorf("body read before forwarding: %v, want %v", readBefore > 0, tc.wantRead)
			}
			if forwarded != payload {
				t.Errorf("forwarded body = %q", forwarded)
			}
		})
	}
}
