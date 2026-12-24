package main

import (
	"encoding/json"
	"net/http"
	"os"
	"reflect"
	"strings"
	"testing"

	"github.com/shukebeta/agent-quota-gateway/internal/configfile"
)

// TestKnownNickUndeclaredBaseURL pins issue #412 on both endpoints that can
// reuse a stored credential: it may only go to a base_url its nick is already
// declared with. Any other URL needs the credential in the request.
func TestKnownNickUndeclaredBaseURL(t *testing.T) {
	const (
		declaredURL = "https://member.example" // auto/a in issue365PersistedGateway
		secondURL   = "https://second.example"
		otherURL    = "https://typo.example"
	)
	endpoints := []struct {
		name string
		// prepare runs before the add; path and body address nick a in pool dst.
		prepare func(t *testing.T, origin string)
		path    string
		body    map[string]string
		success int
	}{
		{
			name: "add member",
			prepare: func(t *testing.T, origin string) {
				postJSON(t, origin+"/_gateway/pool", `{"name":"dst"}`, http.StatusCreated)
			},
			path:    "/_gateway/pool/dst/member/a",
			body:    map[string]string{},
			success: http.StatusOK,
		},
		{
			name:    "create pool",
			prepare: func(*testing.T, string) {},
			path:    "/_gateway/pool",
			body:    map[string]string{"name": "dst", "nick": "a"},
			success: http.StatusCreated,
		},
	}
	cases := []struct {
		name       string
		secondDecl bool // a is also declared with secondURL, in pool "second"
		credential string
		baseURL    string
		wantURL    string // empty means the request must be refused
	}{
		{name: "undeclared URL refused", baseURL: otherURL},
		{name: "comparison is exact", baseURL: declaredURL + "/"},
		{name: "omitted URL", wantURL: declaredURL},
		{name: "declared URL", baseURL: declaredURL, wantURL: declaredURL},
		{name: "own credential with undeclared URL", credential: "cred-a", baseURL: otherURL, wantURL: otherURL},
		{name: "first of two declared URLs", secondDecl: true, baseURL: declaredURL, wantURL: declaredURL},
		{name: "second of two declared URLs", secondDecl: true, baseURL: secondURL, wantURL: secondURL},
		{name: "neither of two declared URLs refused", secondDecl: true, baseURL: otherURL},
	}
	for _, ep := range endpoints {
		for _, tc := range cases {
			t.Run(ep.name+"/"+tc.name, func(t *testing.T) {
				pools, cfgPath, origin := issue365PersistedGateway(t)
				if tc.secondDecl {
					postJSON(t, origin+"/_gateway/pool",
						`{"name":"second","nick":"a","credential":"cred-a","base_url":"`+secondURL+`"}`, http.StatusCreated)
				}
				ep.prepare(t, origin)
				// Flush the setup, so a later disk change can only come from
				// the request under test.
				postJSON(t, origin+"/_gateway/pool", `{"name":"setup-done"}`, http.StatusCreated)
				waitForDiskContain(t, cfgPath, "setup-done")
				before := pools.CurrentRegistry().Spec()
				diskBefore, err := os.ReadFile(cfgPath)
				if err != nil {
					t.Fatalf("read config: %v", err)
				}

				body := map[string]string{}
				for k, v := range ep.body {
					body[k] = v
				}
				if tc.credential != "" {
					body["credential"] = tc.credential
				}
				if tc.baseURL != "" {
					body["base_url"] = tc.baseURL
				}
				raw, err := json.Marshal(body)
				if err != nil {
					t.Fatalf("marshal body: %v", err)
				}
				status, resp := postCapture(t, origin+ep.path, strings.NewReader(string(raw)))

				if tc.wantURL != "" {
					if status != ep.success {
						t.Fatalf("status=%d body=%s, want %d", status, resp, ep.success)
					}
					got, ok := pools.CurrentRegistry().ResolveIn("dst", "a")
					if !ok || got.Credential != "cred-a" || got.BaseURL != tc.wantURL {
						t.Fatalf("dst/a=%+v ok=%v, want cred-a at %s", got, ok, tc.wantURL)
					}
					return
				}

				if status != http.StatusBadRequest {
					t.Fatalf("status=%d body=%s, want 400", status, resp)
				}
				if !strings.Contains(resp, "credential is required: base_url differs from the one declared for nick a") {
					t.Errorf("body=%s, want the undeclared-base_url reason", resp)
				}
				if strings.Contains(resp, "cred-a") {
					t.Errorf("body leaked the credential: %s", resp)
				}
				if after := pools.CurrentRegistry().Spec(); !reflect.DeepEqual(after, before) {
					t.Errorf("refusal changed the declaration:\nbefore=%+v\nafter=%+v", before, after)
				}
				if disk, err := os.ReadFile(cfgPath); err != nil || string(disk) != string(diskBefore) {
					t.Errorf("refusal changed the config file (err=%v):\n%s", err, disk)
				}

				// The writer is debounced, so the read above could be too early.
				// The next flush would carry anything the refusal left behind.
				postJSON(t, origin+"/_gateway/pool", `{"name":"sentinel"}`, http.StatusCreated)
				waitForDiskContain(t, cfgPath, "sentinel")
				_, persisted, err := configfile.LoadFile(cfgPath)
				if err != nil {
					t.Fatalf("LoadFile: %v", err)
				}
				got := persisted.Spec()
				before.Pools["sentinel"] = got.Pools["sentinel"]
				if !reflect.DeepEqual(got, before) {
					t.Errorf("refusal reached the config file:\nbefore=%+v\ndisk=%+v", before, got)
				}
			})
		}
	}
}
