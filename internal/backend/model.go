package backend

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"strings"
)

// maxInspectedBody is the largest request body whose model the gateway reads:
// 128 MiB. Anthropic documents 128 MB as the Messages API request limit
// (https://platform.claude.com/docs/en/api/errors#request-size-limits), so
// every request the API accepts is covered. A larger body is forwarded and
// routed as if its model were unknown.
const maxInspectedBody = 128 << 20

// isMessagesRequest reports whether r is the one request whose body the gateway
// may look into.
func isMessagesRequest(r *http.Request) bool {
	return r.Method == http.MethodPost && r.URL.Path == "/v1/messages"
}

// requestModelFamily returns the family of the top-level "model" in r's JSON
// body, or "" when it cannot tell. It is the only place a request body is
// inspected (issue #435), and it looks at nothing but that field.
//
// The body goes upstream byte for byte: r.Body is replaced with a reader that
// replays what was read here, and ContentLength is untouched. The whole body
// has to be read because clients differ in key order: Claude Code sends
// "model" first, others send it after "messages".
func requestModelFamily(r *http.Request, limit int64) string {
	if r.Body == nil || r.Body == http.NoBody || r.ContentLength == 0 || r.ContentLength > limit {
		return ""
	}
	orig := r.Body
	// One byte past the limit tells a body of exactly the limit from a longer
	// one of undeclared length.
	head, err := io.ReadAll(io.LimitReader(orig, limit+1))
	replay := io.Reader(bytes.NewReader(head))
	switch {
	case err != nil:
		// The upstream must see the same broken upload it would have seen
		// without this read, not a truncated body that looks complete.
		replay = io.MultiReader(replay, errReader{err})
	case int64(len(head)) > limit:
		replay = io.MultiReader(replay, orig)
	}
	r.Body = replayedBody{Reader: replay, Closer: orig}
	if err != nil || int64(len(head)) > limit {
		return ""
	}
	var req struct {
		Model string `json:"model"`
	}
	if json.Unmarshal(head, &req) != nil {
		return ""
	}
	return modelFamily(req.Model)
}

type replayedBody struct {
	io.Reader
	io.Closer
}

type errReader struct{ err error }

func (e errReader) Read([]byte) (int, error) { return 0, e.err }

const maxModelNameSize = 64

// modelFamily names the group of models that share one scoped limit: the first
// alphabetic token after "claude-", so claude-fable-5-1 is "fable" and
// claude-3-5-sonnet-20241022 is "sonnet". Any other name is its own family.
//
// The result is persisted and shown on the dashboard, and it comes from the
// client, so an overlong name or one with unexpected characters has no family.
func modelFamily(model string) string {
	model = strings.ToLower(model)
	if model == "" || len(model) > maxModelNameSize {
		return ""
	}
	for _, c := range model {
		if !isLetter(c) && (c < '0' || c > '9') && !strings.ContainsRune("._:/-", c) {
			return ""
		}
	}
	if rest, ok := strings.CutPrefix(model, "claude-"); ok {
		for _, token := range strings.Split(rest, "-") {
			if token != "" && strings.IndexFunc(token, func(c rune) bool { return !isLetter(c) }) < 0 {
				return token
			}
		}
	}
	return model
}

func isLetter(c rune) bool { return c >= 'a' && c <= 'z' }
