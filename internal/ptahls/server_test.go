package ptahls

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"strings"
	"testing"
	"unicode/utf16"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/annotation"
	"ptah.run/core/schemaext"
)

func TestRunPublishesUTF16DiagnosticsAndHandlesExit(t *testing.T) {
	c := qt.New(t)

	const uri = "file:///workspace/model.go"
	text := `//ptah:schema:field comment="привет" defaul="x"`
	input := framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "initialize",
		"params":  make(map[string]any),
	}) + framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"method":  "textDocument/didOpen",
		"params": map[string]any{
			"textDocument": map[string]any{
				"uri":  uri,
				"text": text,
			},
		},
	}) + framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"method":  "textDocument/didClose",
		"params": map[string]any{
			"textDocument": map[string]any{"uri": uri},
		},
	}) + framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "shutdown",
		"params":  make(map[string]any),
	}) + framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"method":  "exit",
	})

	var out bytes.Buffer
	err := RunWithOptions(context.Background(), strings.NewReader(input), &out, ServerOptions{Version: "v-test", Annotations: annotation.None()})
	c.Assert(err, qt.IsNil)

	messages := readFramedMessages(c, out.String())
	c.Assert(messages, qt.HasLen, 4)

	initialize := decodeResult(c, messages[0])
	c.Assert(initialize["serverInfo"], qt.DeepEquals, map[string]any{
		"name":    "ptah-ls",
		"version": "v-test",
	})
	c.Assert(initialize["capabilities"].(map[string]any)["completionProvider"], qt.DeepEquals, map[string]any{
		"triggerCharacters": []any{" "},
	})

	params := decodeDiagnostics(c, messages[1])
	c.Assert(params.URI, qt.Equals, uri)
	c.Assert(params.Diagnostics, qt.HasLen, 1)
	c.Assert(params.Diagnostics[0].Code, qt.Equals, "PTAH002")
	c.Assert(params.Diagnostics[0].Range.Start.Character, qt.Equals, byteOffsetToUTF16(text, strings.Index(text, "defaul")))

	clearParams := decodeDiagnostics(c, messages[2])
	c.Assert(clearParams.Diagnostics, qt.HasLen, 0)
	c.Assert(string(messages[2].Params), qt.Contains, `"diagnostics":[]`)
}

// The server knows the directives of the further sets it is given beside its
// runtime's: a directive only such a set declares is not reported as unknown,
// while a server without the set reports it.
func TestRunKnowsTheDirectivesOfFurtherSets(t *testing.T) {
	gadget, err := annotation.NewSet(annotation.Extension{
		Owner:      "example.org/gadget",
		Coverage:   annotation.Unlimited(func() (schemaext.Coverage, error) { return schemaext.Coverage{}, nil }),
		Directives: []annotation.Directive{{Name: "ptah:schema:gadget", Scopes: []annotation.Scope{annotation.ScopeStruct}}},
		Decode:     func(annotation.Declaration) ([]annotation.Contribution, error) { return nil, nil },
	})
	qt.New(t).Assert(err, qt.IsNil)
	for _, row := range []struct {
		name        string
		more        []annotation.Set
		diagnostics int
	}{
		{"with the set", []annotation.Set{gadget}, 0},
		{"without it", nil, 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			input := framedMessage(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": make(map[string]any)}) +
				framedMessage(map[string]any{"jsonrpc": "2.0", "method": "textDocument/didOpen", "params": map[string]any{
					"textDocument": map[string]any{"uri": "file:///workspace/model.go", "text": "//ptah:schema:gadget\ntype Gadget struct{}"},
				}}) +
				framedMessage(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "shutdown", "params": make(map[string]any)}) +
				framedMessage(map[string]any{"jsonrpc": "2.0", "method": "exit"})
			var out bytes.Buffer

			err := RunWithOptions(c.Context(), strings.NewReader(input), &out, ServerOptions{Annotations: annotation.None(), More: row.more})

			c.Assert(err, qt.IsNil)
			messages := readFramedMessages(c, out.String())
			c.Assert(messages, qt.HasLen, 3)
			c.Assert(decodeDiagnostics(c, messages[1]).Diagnostics, qt.HasLen, row.diagnostics)
		})
	}
}

func TestRunReturnsErrorWhenExitArrivesBeforeShutdown(t *testing.T) {
	c := qt.New(t)

	err := RunWithOptions(context.Background(), strings.NewReader(framedMessage(map[string]any{
		"jsonrpc": "2.0",
		"method":  "exit",
	})), &bytes.Buffer{}, ServerOptions{Annotations: annotation.None()})

	c.Assert(err, qt.ErrorIs, errExitBeforeShutdown)
}

func TestReadMessageRejectsOversizedContentLength(t *testing.T) {
	c := qt.New(t)

	s := &server{reader: bufio.NewReader(strings.NewReader("Content-Length: 16777217\r\n\r\n"))}
	_, err := s.readMessage()

	c.Assert(err, qt.ErrorMatches, "Content-Length 16777217 exceeds limit")
}

func framedMessage(payload any) string {
	body, err := json.Marshal(payload)
	if err != nil {
		panic(err)
	}
	return fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(body), body)
}

func readFramedMessages(c *qt.C, text string) []rpcMessage {
	c.Helper()

	s := &server{reader: bufio.NewReader(strings.NewReader(text))}
	var messages []rpcMessage
	for {
		msg, err := s.readMessage()
		if err != nil {
			c.Assert(err, qt.ErrorIs, io.EOF)
			return messages
		}
		messages = append(messages, msg)
	}
}

func decodeResult(c *qt.C, msg rpcMessage) map[string]any {
	c.Helper()

	raw, err := json.Marshal(msg.Result)
	c.Assert(err, qt.IsNil)
	var result map[string]any
	c.Assert(json.Unmarshal(raw, &result), qt.IsNil)
	return result
}

func decodeDiagnostics(c *qt.C, msg rpcMessage) publishDiagnosticsParams {
	c.Helper()

	var params publishDiagnosticsParams
	c.Assert(json.Unmarshal(msg.Params, &params), qt.IsNil)
	return params
}

func TestRunRecoversAtNextFrame(t *testing.T) {
	for _, tc := range []struct {
		name, body string
		code       int
	}{
		{"invalid JSON", "{bad", -32700},
		{"batch", "[]", -32600},
		{"wrong method type", `{"jsonrpc":"2.0","method":4}`, -32600},
		{"oversized", strings.Repeat("x", maxContentLength+1), -32600},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := qt.New(t)
			input := fmt.Sprintf("Content-Length: %d\r\n\r\n%s", len(tc.body), tc.body) +
				framedMessage(map[string]any{"jsonrpc": "2.0", "id": int64(9007199254740993), "method": "initialize"})
			var out bytes.Buffer
			c.Assert(RunWithOptions(c.Context(), strings.NewReader(input), &out, ServerOptions{Annotations: annotation.None()}), qt.IsNil)
			messages := readFramedMessages(c, out.String())
			c.Assert(messages, qt.HasLen, 2)
			c.Assert(messages[0].Error, qt.IsNotNil)
			c.Assert(messages[0].Error.Code, qt.Equals, tc.code)
			c.Assert(out.String(), qt.Contains, `"id":null`)
			c.Assert(out.String(), qt.Contains, `"id":9007199254740993`)
		})
	}
}

func TestRunRespondsOnlyToRequestsInOrder(t *testing.T) {
	c := qt.New(t)
	input := framedMessage(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "textDocument/hover"}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "id": 2, "method": "initialize"}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "method": "textDocument/didOpen", "params": false}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "method": "textDocument/hover"}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "id": 7, "result": nil}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "id": 3, "method": "shutdown"}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "id": 4, "method": "initialize"})
	var out bytes.Buffer
	c.Assert(RunWithOptions(c.Context(), strings.NewReader(input), &out, ServerOptions{Annotations: annotation.None()}), qt.IsNil)
	messages := readFramedMessages(c, out.String())
	c.Assert(messages, qt.HasLen, 4)
	c.Assert(messages[0].Error.Code, qt.Equals, -32002)
	c.Assert(messages[3].Error.Code, qt.Equals, -32600)
}

const documentURI = "file:///workspace/model.go"

// runDocument opens text in a server, sends the messages and ends the session.
// It returns the messages the server sent after its answer to initialize.
func runDocument(c *qt.C, text string, messages ...map[string]any) []rpcMessage {
	c.Helper()
	input := framedMessage(map[string]any{"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": make(map[string]any)}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "method": "textDocument/didOpen", "params": map[string]any{
			"textDocument": map[string]any{"uri": documentURI, "text": text},
		}})
	for _, message := range messages {
		input += framedMessage(message)
	}
	input += framedMessage(map[string]any{"jsonrpc": "2.0", "id": 99, "method": "shutdown", "params": make(map[string]any)}) +
		framedMessage(map[string]any{"jsonrpc": "2.0", "method": "exit"})
	var out bytes.Buffer
	c.Assert(RunWithOptions(c.Context(), strings.NewReader(input), &out, ServerOptions{Annotations: annotation.None()}), qt.IsNil)
	received := readFramedMessages(c, out.String())
	c.Assert(len(received) > 1, qt.IsTrue)
	return received[1:]
}

// at is the request an editor sends with the cursor behind the first line's
// text up to and including before. The protocol counts the cursor in UTF-16
// units.
func at(c *qt.C, method, text, before string) map[string]any {
	c.Helper()
	index := strings.Index(text, before)
	c.Assert(index >= 0, qt.IsTrue, qt.Commentf("%q is not in %q", before, text))
	units := len(utf16.Encode([]rune(text[:index+len(before)])))
	return map[string]any{"jsonrpc": "2.0", "id": 2, "method": method, "params": map[string]any{
		"textDocument": map[string]any{"uri": documentURI},
		"position":     map[string]any{"line": 0, "character": units},
	}}
}

func TestRunAnalyzesAChangedDocument(t *testing.T) {
	c := qt.New(t)
	changed := `//ptah:schema:field comment="привет" defaul="x"`

	received := runDocument(c, `//ptah:schema:field name="id"`, map[string]any{
		"jsonrpc": "2.0", "method": "textDocument/didChange", "params": map[string]any{
			"textDocument":   map[string]any{"uri": documentURI},
			"contentChanges": []any{map[string]any{"text": changed}},
		},
	})

	c.Assert(received, qt.HasLen, 3)
	c.Assert(decodeDiagnostics(c, received[0]).Diagnostics, qt.HasLen, 0)
	after := decodeDiagnostics(c, received[1])
	c.Assert(after.URI, qt.Equals, documentURI)
	c.Assert(after.Diagnostics, qt.HasLen, 1)
	c.Assert(after.Diagnostics[0].Code, qt.Equals, "PTAH002")
	c.Assert(after.Diagnostics[0].Range.Start.Character, qt.Equals, len([]rune(changed[:strings.Index(changed, "defaul")])))
}

// The emoji takes two units in the protocol and four bytes in the document, and
// each Cyrillic letter one unit and two bytes. A cursor taken as a byte offset
// stands eight bytes too far left, which is inside the value of comment.
func TestRunCompletesBehindTextOutsideASCII(t *testing.T) {
	c := qt.New(t)
	text := `//ptah:schema:field comment="Привет 😀" `

	received := runDocument(c, text, at(c, "textDocument/completion", text, `😀" `))

	c.Assert(received, qt.HasLen, 3)
	raw, err := json.Marshal(received[1].Result)
	c.Assert(err, qt.IsNil)
	var items []struct {
		Label string `json:"label"`
	}
	c.Assert(json.Unmarshal(raw, &items), qt.IsNil, qt.Commentf("%s", raw))
	labels := make([]string, 0, len(items))
	for _, item := range items {
		labels = append(labels, item.Label)
	}
	c.Assert(labels, qt.Contains, "name")
	c.Assert(labels, qt.Contains, "not_null")
	c.Assert(labels, qt.Not(qt.Contains), "comment")
}

func TestRunHoversBehindTextOutsideASCII(t *testing.T) {
	const annotated = `//ptah:schema:field comment="Привет 😀" name="id"`
	for _, row := range []struct {
		name, text, before string
		known              bool
	}{
		{name: "on an attribute of an annotation", text: annotated, before: "na", known: true},
		{name: "in code", text: `var greeting = "Привет 😀"` + "\n" + annotated, before: "😀", known: false},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			received := runDocument(c, row.text, at(c, "textDocument/hover", row.text, row.before))

			c.Assert(received, qt.HasLen, 3)
			c.Assert(received[1].Error, qt.IsNil)
			raw, err := json.Marshal(received[1].Result)
			c.Assert(err, qt.IsNil)
			c.Assert(strings.Contains(string(raw), "ptah:schema:field"), qt.Equals, row.known, qt.Commentf("%s", raw))
			c.Assert(string(raw) == "null", qt.Equals, !row.known, qt.Commentf("%s", raw))
		})
	}
}
