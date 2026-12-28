package ptahls

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"

	"ptah.run/core/annotation"
	"ptah.run/internal/annotationmeta"
	"ptah.run/internal/annotationparse"
)

const maxContentLength = 16 << 20

var (
	errExit               = errors.New("lsp exit")
	errExitBeforeShutdown = errors.New("lsp exit before shutdown")
)

// ServerOptions configures the Ptah LSP server.
type ServerOptions struct {
	Version string
	// Annotations selects the feature owners whose directives the server
	// knows beside the frontend's own. The zero value is refused; pass
	// annotation.None for the frontend's own directives only.
	Annotations annotation.Set
	// More are further sets whose directives the server knows beside those
	// of Annotations, such as the directives official providers published
	// for engines Annotations' runtime does not serve.
	More []annotation.Set
}

// RunWithOptions serves the Ptah LSP protocol with explicit server metadata.
func RunWithOptions(ctx context.Context, reader io.Reader, writer io.Writer, opts ServerOptions) error {
	catalog, err := annotationmeta.NewCatalog(opts.Annotations, opts.More...)
	if err != nil {
		return fmt.Errorf("ptah-ls: %w", err)
	}
	server := &server{
		reader:  bufio.NewReader(reader),
		writer:  writer,
		docs:    make(map[string]string),
		version: opts.Version,
		catalog: catalog,
	}
	return server.run(ctx)
}

type server struct {
	reader      *bufio.Reader
	writer      io.Writer
	mu          sync.Mutex
	docs        map[string]string
	version     string
	catalog     annotationmeta.Catalog
	initialized bool
	shutdown    bool
}

type rpcMessage struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  any             `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type textDocumentIdentifier struct {
	URI string `json:"uri"`
}

type position struct {
	Line      int `json:"line"`
	Character int `json:"character"`
}

type rangeValue struct {
	Start position `json:"start"`
	End   position `json:"end"`
}

type textDocumentItem struct {
	URI  string `json:"uri"`
	Text string `json:"text"`
}

type didOpenParams struct {
	TextDocument textDocumentItem `json:"textDocument"`
}

type contentChange struct {
	Text string `json:"text"`
}

type didChangeParams struct {
	TextDocument   textDocumentIdentifier `json:"textDocument"`
	ContentChanges []contentChange        `json:"contentChanges"`
}

type didCloseParams struct {
	TextDocument textDocumentIdentifier `json:"textDocument"`
}

type hoverParams struct {
	TextDocument textDocumentIdentifier `json:"textDocument"`
	Position     position               `json:"position"`
}

type completionParams hoverParams

type publishDiagnosticsParams struct {
	URI         string          `json:"uri"`
	Diagnostics []lspDiagnostic `json:"diagnostics"`
}

type lspDiagnostic struct {
	Range    rangeValue `json:"range"`
	Severity int        `json:"severity"`
	Code     string     `json:"code"`
	Source   string     `json:"source"`
	Message  string     `json:"message"`
}

type completionItem struct {
	Label         string        `json:"label"`
	Kind          int           `json:"kind,omitempty"`
	Detail        string        `json:"detail,omitempty"`
	Documentation markupContent `json:"documentation"`
}

type markupContent struct {
	Kind  string `json:"kind"`
	Value string `json:"value"`
}

// frameError identifies a bad body whose boundary is still known.
// A framing or transport failure cannot be recovered this way.
type frameError struct {
	code    int
	message string
	discard int64
}

func (e *frameError) Error() string { return e.message }

func (s *server) run(ctx context.Context) error {
	for {
		select {
		case <-ctx.Done():
			return ctx.Err()
		default:
		}
		msg, err := s.readMessage()
		if err != nil {
			if bad, ok := errors.AsType[*frameError](err); ok {
				if err := s.rejectFrame(bad); err != nil {
					return err
				}
				continue
			}
			if err == io.EOF {
				return nil
			}
			return err
		}
		if err := s.handle(msg); err != nil {
			if errors.Is(err, errExit) {
				return nil
			}
			return err
		}
	}
}

func (s *server) rejectFrame(bad *frameError) error {
	if _, err := io.CopyN(io.Discard, s.reader, bad.discard); err != nil {
		return fmt.Errorf("discard LSP body: %w", err)
	}
	return s.respondError(json.RawMessage("null"), bad.code, bad.message)
}

func (s *server) handle(msg rpcMessage) error {
	if msg.Method == "" {
		return nil
	}
	if msg.Method != "exit" {
		switch {
		case s.shutdown || msg.Method == "initialize" && s.initialized:
			return s.respondError(msg.ID, -32600, "invalid request for server state")
		case !s.initialized && msg.Method != "initialize":
			return s.respondError(msg.ID, -32002, "server not initialized")
		}
	}
	switch msg.Method {
	case "initialize":
		if msg.ID == nil {
			return nil
		}
		s.initialized = true
		serverInfo := map[string]string{
			"name": "ptah-ls",
		}
		if s.version != "" {
			serverInfo["version"] = s.version
		}
		return s.respond(msg.ID, map[string]any{
			"capabilities": map[string]any{
				"textDocumentSync": 1,
				"hoverProvider":    true,
				"completionProvider": map[string]any{
					"triggerCharacters": []string{" "},
				},
			},
			"serverInfo": serverInfo,
		})
	case "shutdown":
		if msg.ID == nil {
			return nil
		}
		s.shutdown = true
		return s.respond(msg.ID, nil)
	case "exit":
		if s.shutdown {
			return errExit
		}
		return errExitBeforeShutdown
	default:
		return s.handleDocument(msg)
	}
}

func (s *server) handleDocument(msg rpcMessage) error {
	switch msg.Method {
	case "textDocument/didOpen":
		var params didOpenParams
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return s.respondError(msg.ID, -32602, err.Error())
		}
		s.docs[params.TextDocument.URI] = params.TextDocument.Text
		return s.publishDiagnostics(params.TextDocument.URI)
	case "textDocument/didChange":
		var params didChangeParams
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return s.respondError(msg.ID, -32602, err.Error())
		}
		if len(params.ContentChanges) > 0 {
			s.docs[params.TextDocument.URI] = params.ContentChanges[len(params.ContentChanges)-1].Text
		}
		return s.publishDiagnostics(params.TextDocument.URI)
	case "textDocument/didClose":
		var params didCloseParams
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return s.respondError(msg.ID, -32602, err.Error())
		}
		delete(s.docs, params.TextDocument.URI)
		return s.sendNotification("textDocument/publishDiagnostics", publishDiagnosticsParams{
			URI:         params.TextDocument.URI,
			Diagnostics: make([]lspDiagnostic, 0),
		})
	case "textDocument/hover":
		var params hoverParams
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return s.respondError(msg.ID, -32602, err.Error())
		}
		text := s.docs[params.TextDocument.URI]
		value, ok := Hover(s.catalog, text, fromLSPPosition(text, params.Position))
		if !ok {
			return s.respond(msg.ID, nil)
		}
		return s.respond(msg.ID, map[string]any{
			"contents": markupContent{Kind: "markdown", Value: value},
		})
	case "textDocument/completion":
		var params completionParams
		if err := json.Unmarshal(msg.Params, &params); err != nil {
			return s.respondError(msg.ID, -32602, err.Error())
		}
		text := s.docs[params.TextDocument.URI]
		return s.respond(msg.ID, toCompletionItems(Complete(s.catalog, text, fromLSPPosition(text, params.Position))))
	default:
		return s.respondError(msg.ID, -32601, "method not found")
	}
}

func (s *server) publishDiagnostics(uri string) error {
	text := s.docs[uri]
	diagnostics := Analyze(s.catalog, text)
	return s.sendNotification("textDocument/publishDiagnostics", publishDiagnosticsParams{
		URI:         uri,
		Diagnostics: toLSPDiagnostics(text, diagnostics),
	})
}

func (s *server) readMessage() (rpcMessage, error) {
	contentLength := -1
	for {
		line, err := s.reader.ReadString('\n')
		if err != nil {
			return rpcMessage{}, err
		}
		line = strings.TrimRight(line, "\r\n")
		if line == "" {
			break
		}
		name, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(name), "Content-Length") {
			n, err := strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return rpcMessage{}, fmt.Errorf("invalid Content-Length %q: %w", value, err)
			}
			contentLength = n
		}
	}
	if contentLength < 0 {
		return rpcMessage{}, fmt.Errorf("missing Content-Length header")
	}
	if contentLength > maxContentLength {
		return rpcMessage{}, &frameError{code: -32600, message: fmt.Sprintf("Content-Length %d exceeds limit", contentLength), discard: int64(contentLength)}
	}
	body := make([]byte, contentLength)
	if _, err := io.ReadFull(s.reader, body); err != nil {
		return rpcMessage{}, err
	}
	var msg rpcMessage
	if err := json.Unmarshal(body, &msg); err != nil {
		code := -32600
		if !json.Valid(body) {
			code = -32700
		}
		return rpcMessage{}, &frameError{code: code, message: "decode LSP message: " + err.Error()}
	}
	if bytes.Equal(bytes.TrimSpace(body), []byte("null")) {
		return rpcMessage{}, &frameError{code: -32600, message: "expected an LSP object"}
	}
	return msg, nil
}

func (s *server) respond(id json.RawMessage, result any) error {
	if id == nil {
		return nil
	}
	return s.writePayload(map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  result,
	})
}

func (s *server) respondError(id json.RawMessage, code int, message string) error {
	if id == nil {
		return nil
	}
	return s.writeMessage(rpcMessage{
		JSONRPC: "2.0",
		ID:      id,
		Error:   &rpcError{Code: code, Message: message},
	})
}

func (s *server) sendNotification(method string, params any) error {
	raw, err := json.Marshal(params)
	if err != nil {
		return err
	}
	return s.writeMessage(rpcMessage{
		JSONRPC: "2.0",
		Method:  method,
		Params:  raw,
	})
}

func (s *server) writeMessage(msg rpcMessage) error {
	return s.writePayload(msg)
}

func (s *server) writePayload(payload any) error {
	body, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	var buf bytes.Buffer
	fmt.Fprintf(&buf, "Content-Length: %d\r\n\r\n", len(body))
	buf.Write(body)
	_, err = s.writer.Write(buf.Bytes())
	return err
}

func toLSPDiagnostics(text string, diagnostics []Diagnostic) []lspDiagnostic {
	out := make([]lspDiagnostic, 0, len(diagnostics))
	for _, diagnostic := range diagnostics {
		out = append(out, lspDiagnostic{
			Range:    toLSPRange(text, diagnostic.Range),
			Severity: int(diagnostic.Severity),
			Code:     diagnostic.Code,
			Source:   diagnostic.Source,
			Message:  diagnostic.Message,
		})
	}
	return out
}

func toLSPRange(text string, r annotationparse.Range) rangeValue {
	return rangeValue{
		Start: toLSPPosition(text, r.Start),
		End:   toLSPPosition(text, r.End),
	}
}

func toLSPPosition(text string, pos annotationparse.Position) position {
	line, ok := lineAt(text, pos.Line)
	if !ok {
		return position{Line: pos.Line, Character: pos.Character}
	}
	return position{Line: pos.Line, Character: byteOffsetToUTF16(line, pos.Character)}
}

func fromLSPPosition(text string, pos position) annotationparse.Position {
	line, ok := lineAt(text, pos.Line)
	if !ok {
		return annotationparse.Position{Line: pos.Line, Character: pos.Character}
	}
	return annotationparse.Position{Line: pos.Line, Character: utf16ToByteOffset(line, pos.Character)}
}

func lineAt(text string, lineNo int) (string, bool) {
	if lineNo < 0 {
		return "", false
	}
	for i, line := range strings.Split(text, "\n") {
		if i == lineNo {
			return line, true
		}
	}
	return "", false
}

func byteOffsetToUTF16(line string, offset int) int {
	if offset <= 0 {
		return 0
	}
	units := 0
	for byteIndex, r := range line {
		if byteIndex >= offset {
			return units
		}
		units += utf16RuneLen(r)
	}
	return units
}

func utf16ToByteOffset(line string, character int) int {
	if character <= 0 {
		return 0
	}
	units := 0
	for byteIndex, r := range line {
		next := units + utf16RuneLen(r)
		if next > character {
			return byteIndex
		}
		units = next
	}
	return len(line)
}

func utf16RuneLen(r rune) int {
	if r >= 0x10000 {
		return 2
	}
	return 1
}

func toCompletionItems(completions []Completion) []completionItem {
	items := make([]completionItem, 0, len(completions))
	for _, completion := range completions {
		items = append(items, completionItem{
			Label:         completion.Label,
			Kind:          10,
			Detail:        completion.Detail,
			Documentation: markupContent{Kind: "markdown", Value: completion.Documentation},
		})
	}
	return items
}
