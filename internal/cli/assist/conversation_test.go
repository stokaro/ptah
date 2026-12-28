package assist_test

import (
	"encoding/json"
	"io"
	"net/http"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

func TestExplainApprovalStaysOnStderr(t *testing.T) {
	for _, format := range []string{"json", "jsonl"} {
		t.Run(format, func(t *testing.T) {
			c := qt.New(t)
			stub := &scripted{bodies: []string{toolAnswer("read_database", "{}"), textAnswer("done")}}
			config := configHome(c, profileFor(endpoint(c, stub.handler())))
			out, diag, err := converse(c, config, "n\n", "explain", "--ephemeral", "--database-url", "postgres://db.invalid/shop", "--database-class", "dev", "--allow-database-inspect", "ask", "--format", format, "read")
			c.Assert(err, qt.IsNil)
			c.Assert(diag, qt.Contains, "Allow?")
			c.Assert(out, qt.Not(qt.Contains), "Allow?")
			dec := json.NewDecoder(strings.NewReader(out))
			for dec.More() {
				var item map[string]any
				c.Assert(dec.Decode(&item), qt.IsNil)
			}
			c.Assert(out, qt.Contains, "done")
		})
	}
}

func TestExplainTerminalText(t *testing.T) {
	c := qt.New(t)
	chat := func(w http.ResponseWriter, _ *http.Request) {
		_, _ = io.WriteString(w, "data: {\"choices\":[{\"delta\":{\"content\":\"a\\u001b\"}}]}\n\ndata: {\"choices\":[{\"delta\":{\"content\":\"[2J\\u009b\\r\\t字\\n\"},\"finish_reason\":\"stop\"}]}\n\ndata: [DONE]\n\n")
	}
	config := configHome(c, profileFor(endpoint(c, chat)))
	out, _, err := converse(c, config, "", "explain", "--ephemeral", "tell me")
	c.Assert(err, qt.IsNil)
	c.Assert(out, qt.Contains, "a[2J\t字\n")
}

func TestExplainJSONPreservesText(t *testing.T) {
	c := qt.New(t)
	const answer = "a\x1b[2J\u009b\r\t字\n"
	stub := &scripted{bodies: []string{textAnswer(answer)}}
	config := configHome(c, profileFor(endpoint(c, stub.handler())))
	out, _, err := converse(c, config, "", "explain", "--ephemeral", "--format", "json", "tell me")
	c.Assert(err, qt.IsNil)
	var report struct{ Answer string }
	c.Assert(json.Unmarshal([]byte(out), &report), qt.IsNil)
	c.Assert(report.Answer, qt.Equals, answer)
}

func (s *scripted) failFirstChat(w http.ResponseWriter, r *http.Request) {
	if len(s.requests) == 0 {
		body, _ := io.ReadAll(r.Body)
		s.requests = append(s.requests, string(body))
		http.Error(w, `{"error":{"message":"failed\u001b[H"}}`, http.StatusBadRequest)
		return
	}
	s.handler()(w, r)
}

func TestChatAfterFailureHasNoEmptyAnswer(t *testing.T) {
	c := qt.New(t)
	stub := &scripted{bodies: []string{textAnswer("okay")}}
	config := configHome(c, profileFor(endpoint(c, stub.failFirstChat)))
	out, _, err := converse(c, config, "one\ntwo\n/exit\n", "--ephemeral")
	c.Assert(err, qt.IsNil)
	c.Assert(stub.requests, qt.HasLen, 2)
	c.Assert(stub.requests[1], qt.Not(qt.Contains), `"role":"assistant"`)
	c.Assert(out, qt.Contains, "failed[H")
	c.Assert(out, qt.Contains, "okay")
}
