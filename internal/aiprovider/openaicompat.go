package aiprovider

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"ptah.run/internal/modelendpoint"
)

// OpenAICompatible is the adapter for every endpoint that speaks OpenAI's
// Chat Completions API.
//
// That is one adapter and a large number of destinations: OpenAI itself, Azure
// OpenAI, OpenRouter, LiteLLM and other gateways, vLLM, LM Studio, Ollama, and
// the MLX server. Chat Completions rather than the Responses API on purpose --
// the newer API is the one OpenAI's own CLI has moved to exclusively, and it is
// the one almost nothing else implements, so choosing it would trade every
// local and self-hosted destination for one hosted one.
//
// Measured against an MLX server serving Qwen3.6-27B on 2026-08-23: a tools
// request answers `finish_reason: "tool_calls"` with a `tool_calls` array whose
// entries carry no `index`, and the assistant message carries no `content` key
// at all. Both shapes are read here, because "OpenAI-compatible" describes an
// intent rather than a conformance suite.
type OpenAICompatible struct {
	cfg Config
}

// NewOpenAICompatible builds the adapter.
func NewOpenAICompatible(cfg Config) *OpenAICompatible {
	return &OpenAICompatible{cfg: cfg.withDefaults()}
}

// Profile is the operator's name for this configuration.
func (p *OpenAICompatible) Profile() string { return p.cfg.Profile }

// Model is the configured model identifier.
func (p *OpenAICompatible) Model() string { return p.cfg.Model }

// authorize applies the credential in whichever of the two forms this endpoint
// wants.
//
// Azure OpenAI takes the key in an `api-key` header and everything else takes a
// bearer token. A configured `Authorization` header is sent as it is, so a
// gateway wanting something unusual is reachable without a new adapter. A
// configured `api-key` header selects the Azure form: the credential goes into
// it in place of the configured value.
//
// The request already carries the configured headers, and it is asked rather
// than the configuration, because header names have no letter case.
func (p *OpenAICompatible) authorize(request *http.Request) {
	switch {
	case p.cfg.APIKey == "", len(request.Header.Values("Authorization")) > 0:
		return
	case len(request.Header.Values("api-key")) > 0:
		request.Header.Set("api-key", p.cfg.APIKey)
	default:
		request.Header.Set("Authorization", "Bearer "+p.cfg.APIKey)
	}
}

// chatRequest is the wire shape sent to /chat/completions.
type chatRequest struct {
	Model       string      `json:"model"`
	Messages    []chatWire  `json:"messages"`
	Tools       []toolWire  `json:"tools,omitempty"`
	MaxTokens   int         `json:"max_tokens,omitempty"`
	Temperature *float64    `json:"temperature,omitempty"`
	Stream      bool        `json:"stream"`
	StreamOpts  *streamOpts `json:"stream_options,omitempty"`
	ToolChoice  *any        `json:"tool_choice,omitempty"`
}

// streamOpts is how usage is requested on a streamed answer. It is declared
// because the streaming turn will need it and unset here.
type streamOpts struct {
	IncludeUsage bool `json:"include_usage"`
}

// chatWire is one message on the wire.
type chatWire struct {
	Role       string         `json:"role"`
	Content    string         `json:"content,omitempty"`
	ToolCalls  []toolCallWire `json:"tool_calls,omitempty"`
	ToolCallID string         `json:"tool_call_id,omitempty"`
	Name       string         `json:"name,omitempty"`
}

// toolWire is one tool definition on the wire.
type toolWire struct {
	Type     string       `json:"type"`
	Function functionWire `json:"function"`
}

type functionWire struct {
	Name        string          `json:"name"`
	Description string          `json:"description,omitempty"`
	Parameters  json.RawMessage `json:"parameters,omitempty"`
}

// toolCallWire is one tool call on the wire, in the shape both a strict OpenAI
// answer and a looser local server produce.
type toolCallWire struct {
	ID       string `json:"id"`
	Type     string `json:"type"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// chatResponse is the wire shape read back. A gateway can report a failed
// upstream request in Error, inside an HTTP 200 response.
type chatResponse struct {
	Error   *modelendpoint.Reported `json:"error"`
	ID      string                  `json:"id"`
	Model   string                  `json:"model"`
	Choices []struct {
		FinishReason string `json:"finish_reason"`
		Message      struct {
			Role      string         `json:"role"`
			Content   string         `json:"content"`
			Refusal   string         `json:"refusal"`
			ToolCalls []toolCallWire `json:"tool_calls"`
		} `json:"message"`
	} `json:"choices"`
	Usage struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

// Chat sends one turn.
func (p *OpenAICompatible) Chat(ctx context.Context, req Request) (*Response, error) {
	wire := chatRequest{
		Model:       p.cfg.Model,
		Messages:    p.encodeMessages(req),
		Tools:       encodeTools(req.Tools),
		MaxTokens:   req.MaxOutputTokens,
		Temperature: req.Temperature,
	}
	if req.OnText != nil {
		return p.chatStream(ctx, wire, req.OnText)
	}

	var answer chatResponse
	err := p.cfg.call(ctx, http.MethodPost, "chat/completions", wire, p.authorize,
		func(body *json.Decoder) error {
			answer = chatResponse{}
			if err := body.Decode(&answer); err != nil {
				return err
			}
			return p.cfg.reported(answer.Error)
		})
	if err != nil {
		return nil, err
	}
	if len(answer.Choices) == 0 {
		return nil, p.cfg.wrap(KindMalformedResponse, 0,
			"the endpoint answered with no choices", nil)
	}

	choice := answer.Choices[0]
	var finish chatFinish
	finish.observe(choice.FinishReason, choice.Message.Refusal)
	message := Message{Role: RoleAssistant, Content: choice.Message.Content + choice.Message.Refusal}
	for _, call := range choice.Message.ToolCalls {
		message.ToolCalls = append(message.ToolCalls, ToolCall{
			ID:        call.ID,
			Name:      call.Function.Name,
			Arguments: rawArguments(call.Function.Arguments),
		})
	}
	return &Response{
		Model:      firstNonEmpty(answer.Model, p.cfg.Model),
		Message:    message,
		StopReason: finish.stopReason(len(message.ToolCalls)),
		Usage: Usage{
			InputTokens:       answer.Usage.PromptTokens,
			OutputTokens:      answer.Usage.CompletionTokens,
			CachedInputTokens: answer.Usage.PromptTokensDetails.CachedTokens,
		},
		RequestID: answer.ID,
	}, nil
}

// encodeMessages places the system instruction where this API wants it, which
// is as the first message.
func (p *OpenAICompatible) encodeMessages(req Request) []chatWire {
	wire := make([]chatWire, 0, len(req.Messages)+1)
	if req.System != "" {
		wire = append(wire, chatWire{Role: "system", Content: req.System})
	}
	for _, message := range req.Messages {
		encoded := chatWire{
			Role:       string(message.Role),
			Content:    message.Content,
			ToolCallID: message.ToolCallID,
			Name:       message.ToolName,
		}
		for _, call := range message.ToolCalls {
			encoded.ToolCalls = append(encoded.ToolCalls, toolCallWire{
				ID:   call.ID,
				Type: "function",
				Function: struct {
					Name      string `json:"name"`
					Arguments string `json:"arguments"`
				}{Name: call.Name, Arguments: string(call.Arguments)},
			})
		}
		wire = append(wire, encoded)
	}
	return wire
}

// encodeTools converts tool definitions to the wire shape.
func encodeTools(tools []ToolDefinition) []toolWire {
	if len(tools) == 0 {
		return nil
	}
	wire := make([]toolWire, 0, len(tools))
	for _, tool := range tools {
		wire = append(wire, toolWire{
			Type: "function",
			Function: functionWire{
				Name:        tool.Name,
				Description: tool.Description,
				Parameters:  tool.Schema,
			},
		})
	}
	return wire
}

// rawArguments keeps a tool call's arguments as JSON, tolerating an endpoint
// that sent an empty string for "no arguments".
func rawArguments(arguments string) json.RawMessage {
	if strings.TrimSpace(arguments) == "" {
		return json.RawMessage("{}")
	}
	if !json.Valid([]byte(arguments)) {
		// Preserve a partial argument as data so a failed tool call can still
		// be recorded in the session and in a JSON report.
		quoted, _ := json.Marshal(arguments)
		return quoted
	}
	return json.RawMessage(arguments)
}

// A refusal can arrive as text before an ordinary "stop" finish reason.
// Remember it separately so it cannot hide a missing stream terminator.
type chatFinish struct {
	reason  string
	refused bool
}

func (f *chatFinish) observe(reason, refusal string) {
	if reason != "" {
		f.reason = reason
	}
	if refusal != "" {
		f.refused = true
	}
}

// A local server can return tool calls with no finish reason.
func (f chatFinish) stopReason(toolCalls int) StopReason {
	if f.refused {
		return StopFiltered
	}
	switch f.reason {
	case "stop", "end_turn":
		return StopEnd
	case "tool_calls", "function_call", "tool_use":
		return StopToolCalls
	case "length", "max_tokens":
		return StopMaxTokens
	case "content_filter":
		return StopFiltered
	}
	if f.reason == "" && toolCalls > 0 {
		return StopToolCalls
	}
	if f.reason == "" {
		return StopEnd
	}
	return StopUnknown
}

// firstNonEmpty returns the first non-empty string.
func firstNonEmpty(values ...string) string {
	for _, value := range values {
		if value != "" {
			return value
		}
	}
	return ""
}

// modelList is the wire shape of /models.
type modelList struct {
	Data []struct {
		ID string `json:"id"`
	} `json:"data"`
}

// Probe checks the configuration without sending any project content.
//
// Two requests: the model list, which answers reachability, authentication and
// whether the model is one the endpoint admits to serving; and a trivial tool
// call, which answers the only capability question that decides whether Assist
// can run. The second is measured rather than read off documentation, because a
// deployment that documents tool calling and one that supports it are different
// things.
func (p *OpenAICompatible) Probe(ctx context.Context) (Probe, error) {
	started := time.Now()
	probe := Probe{Provider: p.cfg.Profile, Model: p.cfg.Model}

	var listed modelList
	listErr := p.cfg.call(ctx, http.MethodGet, "models", nil, p.authorize,
		func(body *json.Decoder) error {
			listed = modelList{}
			return body.Decode(&listed)
		})
	if errors.Is(listErr, context.Canceled) {
		return probe, listErr
	}
	switch KindOf(listErr) {
	case KindAuth:
		probe.Reachable = true
		probe.Notes = append(probe.Notes, "the endpoint refused the credential")
		probe.Latency = time.Since(started)
		return probe, nil
	case KindUnreachable, KindTimeout:
		probe.Notes = append(probe.Notes, "the endpoint did not answer: "+listErr.Error())
		probe.Latency = time.Since(started)
		return probe, nil
	}
	probe.Reachable = true
	probe.Authenticated = true
	if listErr != nil {
		// A gateway that serves chat and not /models is common enough that this
		// is a note rather than a failure.
		probe.Notes = append(probe.Notes, "the endpoint served no model list: "+listErr.Error())
	}
	for _, model := range listed.Data {
		if model.ID == p.cfg.Model {
			probe.ModelListed = true
		}
	}
	if !probe.ModelListed && len(listed.Data) > 0 {
		probe.Notes = append(probe.Notes,
			"the model is not in the endpoint's list, which some gateways do not populate")
	}

	answer, err := p.Chat(ctx, probeRequest())
	probe.Latency = time.Since(started)
	if errors.Is(err, context.Canceled) {
		return probe, err
	}
	if err != nil {
		probe.Notes = append(probe.Notes, "the tool-calling check failed: "+err.Error())
		probe.Authenticated = KindOf(err) != KindAuth
		return probe, nil
	}
	probe.checkToolCall(answer)
	return probe, nil
}

// checkToolCall reports a provider cutoff even when a partial call arrived.
func (p *Probe) checkToolCall(answer *Response) {
	switch answer.StopReason {
	case StopMaxTokens:
		p.Notes = append(p.Notes, "the provider cut off the tool-calling check at its output limit")
	case StopFiltered, StopUnknown:
		p.Notes = append(p.Notes, "the provider stopped the tool-calling check: "+string(answer.StopReason))
	default:
		p.ToolCalling = len(answer.Message.ToolCalls) > 0
		if !p.ToolCalling {
			p.Notes = append(p.Notes, "the model answered with text where a tool call was the only sensible answer")
		}
	}
}

// probeRequest is the smallest request that distinguishes a model that can call
// a tool from one that cannot.
//
// It carries no project content, which is #1488's requirement for this check:
// an operator testing a provider configuration has not agreed to send their
// schema anywhere yet.
func probeRequest() Request {
	return Request{
		System: "You verify connectivity. Call the tool. Do not answer in words.",
		Messages: []Message{{
			Role:    RoleUser,
			Content: "Call ptah_connectivity_check with ok set to true.",
		}},
		Tools: []ToolDefinition{{
			Name:        "ptah_connectivity_check",
			Description: "Confirm that tool calling works. Call this and nothing else.",
			Schema: json.RawMessage(
				`{"type":"object","properties":{"ok":{"type":"boolean"}},"required":["ok"]}`),
		}},
	}
}

// chunkResponse is one streamed event from /chat/completions.
//
// The shape mirrors chatResponse with `delta` where that has `message`, and
// every field is optional: an endpoint may send a chunk carrying only a role,
// only usage, or only a finish reason.
type chunkResponse struct {
	Error   *modelendpoint.Reported `json:"error"`
	ID      string                  `json:"id"`
	Model   string                  `json:"model"`
	Choices []struct {
		FinishReason string `json:"finish_reason"`
		Delta        struct {
			Content   string              `json:"content"`
			Refusal   string              `json:"refusal"`
			ToolCalls []toolCallDeltaWire `json:"tool_calls"`
		} `json:"delta"`
	} `json:"choices"`
	Usage *struct {
		PromptTokens        int `json:"prompt_tokens"`
		CompletionTokens    int `json:"completion_tokens"`
		PromptTokensDetails struct {
			CachedTokens int `json:"cached_tokens"`
		} `json:"prompt_tokens_details"`
	} `json:"usage"`
}

// toolCallDeltaWire is one tool call arriving in pieces.
//
// An omitted index is distinct from an explicit zero on a parallel call.
type toolCallDeltaWire struct {
	Index    *int   `json:"index"`
	ID       string `json:"id"`
	Function struct {
		Name      string `json:"name"`
		Arguments string `json:"arguments"`
	} `json:"function"`
}

// chatStream sends one streamed turn and assembles it into an ordinary answer.
//
// The prose reaches onText as it arrives. Tool calls do not: they are collected
// by index and returned complete, because a caller acting on half of an
// argument list is the failure this design exists to prevent.
func (p *OpenAICompatible) chatStream(
	ctx context.Context,
	wire chatRequest,
	onText func(string),
) (*Response, error) {
	wire.Stream = true
	// Usage is not sent on a streamed answer unless it is asked for, and a
	// session that could not report what a turn cost would be a worse record
	// than the unstreamed one it replaces.
	wire.StreamOpts = &streamOpts{IncludeUsage: true}

	var assembled *openAIStreamState
	err := p.cfg.streamCall(ctx, http.MethodPost, "chat/completions", wire, p.authorize,
		func(body io.Reader) (bool, error) {
			assembled = newOpenAIStreamState(p.cfg.reported)
			readErr := readSSE(body, func(event sseEvent) error {
				return assembled.consume(event, onText)
			})
			return assembled.delivered, readErr
		})
	if err != nil {
		return nil, err
	}
	if !assembled.done && assembled.finish.reason == "" {
		return nil, p.cfg.wrap(KindMalformedResponse, 0, "the stream ended without a finish reason or [DONE]", nil)
	}
	if !assembled.sawAnyChoice {
		return nil, p.cfg.wrap(KindMalformedResponse, 0,
			"the endpoint streamed no choices", nil)
	}
	return assembled.response(p.cfg.Model), nil
}

// openAIStreamState accumulates a streamed answer.
type openAIStreamState struct {
	// reported classifies an error the endpoint sends inside the stream.
	reported     func(*modelendpoint.Reported) error
	kept         keptBytes
	id           string
	model        string
	finish       chatFinish
	content      strings.Builder
	calls        map[int]*toolCallDeltaWire
	byID         map[string]*toolCallDeltaWire
	order        []*toolCallDeltaWire
	latest       *toolCallDeltaWire
	done         bool
	usage        Usage
	delivered    bool
	sawAnyChoice bool
}

func newOpenAIStreamState(reported func(*modelendpoint.Reported) error) *openAIStreamState {
	return &openAIStreamState{
		reported: reported,
		calls:    make(map[int]*toolCallDeltaWire),
		byID:     make(map[string]*toolCallDeltaWire),
	}
}

// consume folds one event into the answer being assembled.
func (s *openAIStreamState) consume(event sseEvent, onText func(string)) error {
	if event.Data == doneSentinel {
		s.done = true
		return nil
	}
	var chunk chunkResponse
	if err := json.Unmarshal([]byte(event.Data), &chunk); err != nil {
		return fmt.Errorf("read a streamed chunk: %w", err)
	}
	if err := s.reported(chunk.Error); err != nil {
		return err
	}
	if chunk.ID != "" {
		s.id = chunk.ID
	}
	if chunk.Model != "" {
		s.model = chunk.Model
	}
	if chunk.Usage != nil {
		s.usage = Usage{
			InputTokens:       chunk.Usage.PromptTokens,
			OutputTokens:      chunk.Usage.CompletionTokens,
			CachedInputTokens: chunk.Usage.PromptTokensDetails.CachedTokens,
		}
	}
	for _, choice := range chunk.Choices {
		s.sawAnyChoice = true
		s.finish.observe(choice.FinishReason, choice.Delta.Refusal)
		if text := choice.Delta.Content + choice.Delta.Refusal; text != "" {
			if err := s.kept.add(len(text)); err != nil {
				return err
			}
			s.content.WriteString(text)
			s.delivered = true
			onText(text)
		}
		for _, call := range choice.Delta.ToolCalls {
			if err := s.kept.addCall(call.ID, call.Function.Name, call.Function.Arguments); err != nil {
				return err
			}
			s.foldToolCall(call)
		}
	}
	return nil
}

// A distinct ID starts a new call even when the endpoint reuses an index.
// Anonymous fragments continue the latest call unless they specify an index.
func (s *openAIStreamState) foldToolCall(delta toolCallDeltaWire) {
	call := s.latest
	if delta.Index != nil {
		call = s.calls[*delta.Index]
	}
	if delta.ID != "" {
		if known := s.byID[delta.ID]; known != nil {
			call = known
		} else if call != nil && call.ID != "" {
			call = nil
		}
	}
	if call == nil {
		call = &toolCallDeltaWire{}
		s.order = append(s.order, call)
	}
	if delta.Index != nil {
		s.calls[*delta.Index] = call
	}
	if delta.ID != "" {
		call.ID = delta.ID
		s.byID[delta.ID] = call
	}
	s.latest = call
	if delta.Function.Name != "" {
		call.Function.Name = delta.Function.Name
	}
	call.Function.Arguments += delta.Function.Arguments
}

// response is the assembled turn, in the shape an unstreamed one produces.
func (s *openAIStreamState) response(configured string) *Response {
	message := Message{Role: RoleAssistant, Content: s.content.String()}
	for _, call := range s.order {
		message.ToolCalls = append(message.ToolCalls, ToolCall{
			ID:        call.ID,
			Name:      call.Function.Name,
			Arguments: rawArguments(call.Function.Arguments),
		})
	}
	return &Response{
		Model:      firstNonEmpty(s.model, configured),
		Message:    message,
		StopReason: s.finish.stopReason(len(message.ToolCalls)),
		Usage:      s.usage,
		RequestID:  s.id,
	}
}

// doneSentinel is what an OpenAI-compatible stream sends instead of a final
// chunk. It is not JSON, so it is recognized before anything tries to parse it.
const doneSentinel = "[DONE]"
