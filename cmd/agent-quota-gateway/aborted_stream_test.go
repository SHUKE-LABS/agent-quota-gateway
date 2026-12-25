package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/shukebeta/agent-quota-gateway/internal/activity"
	"github.com/shukebeta/agent-quota-gateway/internal/auto"
	"github.com/shukebeta/agent-quota-gateway/internal/backend"
	"github.com/shukebeta/agent-quota-gateway/internal/logging"
	"github.com/shukebeta/agent-quota-gateway/internal/proxy"
)

// runAbortedStream sends one POST through the logging > activity > resolver >
// proxy chain. The upstream flushes one SSE event and then runs afterEvent;
// once the client has that event, readRest decides how the client goes on.
// It returns the request log entries and the activity series.
func runAbortedStream(t *testing.T, afterEvent http.HandlerFunc, readRest func(body io.Reader, disconnect func())) ([]map[string]any, map[string][]activity.Point) {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "text/event-stream")
		fmt.Fprint(w, "data: first\n\n")
		w.(http.Flusher).Flush()
		afterEvent(w, r)
	}))
	defer upstream.Close()

	scrubPoolEnv(t)
	t.Setenv("AQG_POOL_AUTO_BACKEND_A", "sk-ant-api-aborted-stream")
	registry, err := backend.Load(upstream.URL)
	if err != nil {
		t.Fatalf("backend.Load: %v", err)
	}
	pools := auto.NewPools(registry, nil, nil, io.Discard)
	proxyHandler, err := proxy.New(nil, pools.ModifyResponse)
	if err != nil {
		t.Fatalf("proxy.New: %v", err)
	}

	logFile, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatalf("temp file: %v", err)
	}
	defer logFile.Close()
	oldStderr := os.Stderr
	os.Stderr = logFile
	defer func() { os.Stderr = oldStderr }()

	store := activity.New()
	gw := httptest.NewServer(logging.Middleware(activity.Middleware(store, backend.Middleware(pools, proxyHandler))))
	defer gw.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, gw.URL+"/v1/messages", strings.NewReader(`{}`))
	if err != nil {
		t.Fatalf("request: %v", err)
	}
	req.Header.Set("Authorization", "Bearer auto")
	req.Header.Set("X-Request-Id", "rid-424")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status = %d, want 200", resp.StatusCode)
	}
	first := make([]byte, len("data: first\n\n"))
	if _, err := io.ReadFull(resp.Body, first); err != nil {
		t.Fatalf("first event: %v", err)
	}
	readRest(resp.Body, cancel)

	// Close returns only after every connection is done, so the handler has
	// finished recording by then and no polling is needed.
	gw.Close()

	raw, err := os.ReadFile(logFile.Name())
	if err != nil {
		t.Fatalf("read log: %v", err)
	}
	var entries []map[string]any
	for _, line := range strings.Split(string(raw), "\n") {
		var entry map[string]any
		// Skip anything that is not a request log line, such as
		// diagnostics from the standard library.
		if json.Unmarshal([]byte(line), &entry) == nil && entry["request_id"] != nil {
			entries = append(entries, entry)
		}
	}
	return entries, store.Snapshot(time.Now())
}

func checkAborted(t *testing.T, entries []map[string]any, series map[string][]activity.Point, by string, wantErrors int) {
	t.Helper()
	if len(entries) != 1 {
		t.Fatalf("got %d request log lines, want 1: %v", len(entries), entries)
	}
	for key, want := range map[string]any{
		"method": "POST", "path": "/v1/messages", "status": float64(200), "request_id": "rid-424", "aborted": by,
	} {
		if got := entries[0][key]; got != want {
			t.Errorf("log %s = %v, want %v", key, got, want)
		}
	}
	duration, _ := entries[0]["duration"].(string)
	if d, err := time.ParseDuration(duration); err != nil || d <= 0 {
		t.Errorf("log duration = %q, want a positive duration", duration)
	}

	points := series["/v1/messages"]
	if len(series) != 1 || len(points) != 1 {
		t.Fatalf("activity = %v, want one point for /v1/messages", series)
	}
	if points[0].Volume != 1 || points[0].Errors != wantErrors {
		t.Errorf("activity volume=%d errors=%d, want 1/%d", points[0].Volume, points[0].Errors, wantErrors)
	}
	if points[0].Latency.MaxMs <= 0 {
		t.Errorf("activity maxMs = %v, want the aborted request's duration", points[0].Latency.MaxMs)
	}
}

// TestAbortedStream_upstream: an upstream that breaks off mid-stream is logged
// and counted as an error, and the client still sees a broken transfer.
func TestAbortedStream_upstream(t *testing.T) {
	entries, series := runAbortedStream(t,
		func(http.ResponseWriter, *http.Request) { panic(http.ErrAbortHandler) },
		func(body io.Reader, _ func()) {
			// ReadAll reports a clean end of body as a nil error.
			if _, err := io.ReadAll(body); err == nil {
				t.Error("client saw a clean end of body, want a broken transfer")
			}
		})
	checkAborted(t, entries, series, "upstream", 1)
}

// TestAbortedStream_client: a client that disconnects mid-stream is logged and
// counted, but not as an error.
func TestAbortedStream_client(t *testing.T) {
	entries, series := runAbortedStream(t,
		func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
		func(_ io.Reader, disconnect func()) { disconnect() })
	checkAborted(t, entries, series, "client", 0)
}
