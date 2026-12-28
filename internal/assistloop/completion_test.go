package assistloop_test

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
	"github.com/modelcontextprotocol/go-sdk/mcp"

	"ptah.run/internal/aiprovider"
	"ptah.run/internal/assistloop"
)

type warningSession struct{ assistloop.ToolSession }

func (warningSession) CallTool(context.Context, *mcp.CallToolParams) (*mcp.CallToolResult, error) {
	return &mcp.CallToolResult{
		StructuredContent: map[string]string{"value": strings.Repeat("x", 100)},
		Content:           []mcp.Content{&mcp.TextContent{Text: "answer"}, &mcp.TextContent{Text: "warning: names shortened"}},
	}, nil
}

func TestWarningsSurviveStructuredResults(t *testing.T) {
	for _, test := range []struct {
		name  string
		limit int
		cut   bool
	}{{"full", 1024, false}, {"truncated", 64, true}} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			p := aiprovider.NewFake(aiprovider.ToolTurn("id", "list_verbs", make(map[string]string)), aiprovider.TextTurn("done"))
			loop, err := assistloop.New(assistloop.Options{Provider: p, Tools: warningSession{toolSession(c)}, MaxToolOutputBytes: test.limit})
			c.Assert(err, qt.IsNil)
			result, err := loop.Run(t.Context(), "q")
			c.Assert(err, qt.IsNil)
			c.Assert(result.Tools, qt.HasLen, 1)
			record := result.Tools[0]
			c.Assert(record.Truncated, qt.Equals, test.cut)
			c.Assert(record.Result, qt.Contains, "warning: names shortened")
			c.Assert(record.Result, qt.Contains, `"value"`)
			c.Assert(p.Prompts()[1].Messages[2].Content, qt.Equals, record.Result)
		})
	}
}

func TestIncompleteTurnStopsBeforeAnyTool(t *testing.T) {
	for _, test := range []struct {
		stop aiprovider.StopReason
		want string
	}{{aiprovider.StopFiltered, "filtered"}, {aiprovider.StopUnknown, "unknown"}, {aiprovider.StopMaxTokens, "output limit"}} {
		t.Run(test.want, func(t *testing.T) {
			c := qt.New(t)
			turn := aiprovider.ToolTurn("id", "list_verbs", make(map[string]string))
			turn.StopReason = test.stop
			turn.Message.Content = "partial"
			p := aiprovider.NewFake(turn, aiprovider.TextTurn("ignored"))
			var records []assistloop.ToolRecord
			loop := loopWith(c, p, assistloop.Options{OnTool: func(r assistloop.ToolRecord) { records = append(records, r) }})
			result, err := loop.Run(t.Context(), "q")
			c.Assert(err, qt.IsNotNil)
			c.Assert(string(result.StopReason), qt.Equals, test.want)
			c.Assert(result.Answer, qt.Equals, "partial")
			c.Assert(result.Tools, qt.HasLen, 1)
			c.Assert(result.Tools[0].Failed, qt.IsTrue)
			c.Assert(records, qt.HasLen, 1)
			c.Assert(p.Prompts(), qt.HasLen, 1)
		})
	}
}

func TestFilteredOrUnknownTextIsIncomplete(t *testing.T) {
	for _, test := range []struct {
		stop aiprovider.StopReason
		want string
	}{{aiprovider.StopFiltered, "filtered"}, {aiprovider.StopUnknown, "unknown"}} {
		t.Run(test.want, func(t *testing.T) {
			c := qt.New(t)
			turn := aiprovider.TextTurn("partial")
			turn.StopReason = test.stop
			loop := loopWith(c, aiprovider.NewFake(turn), assistloop.Options{})
			result, err := loop.Run(t.Context(), "q")
			c.Assert(err, qt.IsNotNil)
			c.Assert(string(result.StopReason), qt.Equals, test.want)
			c.Assert(result.Answer, qt.Equals, "partial")
			_, err = json.Marshal(result)
			c.Assert(err, qt.IsNil)
		})
	}
}
