package main

import (
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/quota"
)

const issue406Key = "member-key"

// issue406Case is one production poller provider: its real base URL, the path
// the credential check must use, and its quota endpoint's answer to a dead key.
type issue406Case struct {
	name, baseURL, messagesPath, quotaPath string
	quotaStatus                            int
	quotaBody                              string
	volc                                   bool // VOLC_* pair set (and rejected by quotaStatus)
}

var issue406Cases = []issue406Case{
	{"z.ai", "https://api.z.ai/api/anthropic", "/api/anthropic/v1/messages", "/api/monitor/usage/quota/limit",
		200, `{"code":401,"msg":"token expired or incorrect","success":false}`, false},
	{"minimaxi", "https://api.minimaxi.com/anthropic", "/anthropic/v1/messages", "/v1/token_plan/remains",
		200, `{"base_resp":{"status_code":1004,"status_msg":"login fail"}}`, false},
	{"ark without IAM pair", "https://ark.cn-beijing.volces.com/api/coding", "/api/coding/v1/messages", "/", 200, `{}`, false},
	{"ark with rejected IAM pair", "https://ark.cn-beijing.volces.com/api/coding", "/api/coding/v1/messages", "/", 401, `{}`, true},
}

// issue406Run sends one request-level 401 for member a through the real
// credential probe, whose Messages call upstream answers via messages. It
// returns the client-facing response and the nick the pool routes to next.
func issue406Run(t *testing.T, tc issue406Case, timeout time.Duration, messages http.HandlerFunc) (*http.Response, string) {
	t.Helper()
	ak, sk := "", ""
	if tc.volc {
		ak, sk = "test-ak", "test-sk"
	}
	t.Setenv("VOLC_ACCESSKEY", ak)
	t.Setenv("VOLC_SECRETKEY", sk)

	var probes atomic.Int32
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case tc.messagesPath:
			probes.Add(1)
			if got := r.Header.Get("Authorization"); got != "Bearer "+issue406Key {
				t.Errorf("probe Authorization = %q, want the member credential", got)
			}
			messages(w, r)
		case tc.quotaPath:
			w.WriteHeader(tc.quotaStatus)
			_, _ = io.WriteString(w, tc.quotaBody)
		default:
			t.Errorf("unexpected upstream path %q", r.URL.Path)
		}
	}))
	t.Cleanup(upstream.Close)
	target, _ := url.Parse(upstream.URL)
	client := &http.Client{Transport: redirectTransport{target: target}, Timeout: timeout}

	_, pools := reprobeServer(t, quota.NewStore(), tc.baseURL, issue406Key, client)
	pools.SetCredentialProbe(credentialProbe(client))
	b, ok := pools.CurrentRegistry().ResolveIn("auto", "a")
	if !ok {
		t.Fatal("backend a missing")
	}
	req := httptest.NewRequest(http.MethodPost, "/v1/messages", nil)
	req = req.WithContext(backend.WithBackend(req.Context(), b))
	resp := &http.Response{StatusCode: http.StatusUnauthorized, Header: http.Header{}, Request: req,
		Body: io.NopCloser(strings.NewReader(`{}`))}
	if err := pools.ModifyResponse(resp); err != nil {
		t.Fatalf("ModifyResponse: %v", err)
	}
	if got := probes.Load(); got != 1 {
		t.Errorf("Messages probes = %d, want 1", got)
	}
	next, _, ok, _ := pools.Route("auto")
	if !ok {
		t.Fatal("pool auto unknown")
	}
	return resp, next.Nick
}

// TestIssue406_pollerMemberVerdicts: a poller-tracked member is judged by its
// own credential on the Messages path. Only 401 parks it and fails over; every
// other outcome keeps it serving with the original status and the verdict.
func TestIssue406_pollerMemberVerdicts(t *testing.T) {
	for _, tc := range issue406Cases {
		for status, verdict := range map[int]string{
			http.StatusUnauthorized:    "rejected",
			http.StatusForbidden:       "inconclusive",
			http.StatusOK:              "accepted",
			http.StatusBadRequest:      "accepted",
			http.StatusNotFound:        "accepted",
			http.StatusTooManyRequests: "accepted",
		} {
			t.Run(tc.name+"/"+strconv.Itoa(status), func(t *testing.T) {
				resp, next := issue406Run(t, tc, 0, func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(status) })
				issue406Check(t, resp, next, verdict)
			})
		}
		t.Run(tc.name+"/network error", func(t *testing.T) {
			resp, next := issue406Run(t, tc, 0, func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) })
			issue406Check(t, resp, next, "inconclusive")
		})
		t.Run(tc.name+"/timeout", func(t *testing.T) {
			release := make(chan struct{})
			defer close(release)
			resp, next := issue406Run(t, tc, 50*time.Millisecond, func(http.ResponseWriter, *http.Request) { <-release })
			issue406Check(t, resp, next, "inconclusive")
		})
	}
}

func issue406Check(t *testing.T, resp *http.Response, next, verdict string) {
	t.Helper()
	if verdict == "rejected" {
		if resp.StatusCode != http.StatusServiceUnavailable || next != "b" {
			t.Errorf("status = %d, next = %q; want a 503 failover to b", resp.StatusCode, next)
		}
		return
	}
	body, _ := io.ReadAll(resp.Body)
	if resp.StatusCode != http.StatusUnauthorized || next != "a" || !strings.Contains(string(body), `"`+verdict+`"`) {
		t.Errorf("status = %d, next = %q, body = %s; want 401, a still serving, verdict %s", resp.StatusCode, next, body, verdict)
	}
}
