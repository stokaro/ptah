package embedprovider

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"

	"ptah.run/internal/httpguard"
	"ptah.run/internal/modelendpoint"
	"ptah.run/internal/secretmask"
)

// OpenAICompatibleOptions configures the one adapter this build ships.
//
// "Compatible" means measured against this adapter's contract, and nothing
// more: a server that accepts a similar URL is not thereby supported, and the
// provider test is what turns "it looked right" into "it answered correctly"
// (stokaro/ptah#2068).
type OpenAICompatibleOptions struct {
	// Cosine requires a vector with at least one nonzero component.
	Cosine bool
	// Name is the operator's name for this configuration.
	Name string
	// BaseURL is the endpoint root, for example http://localhost:11434/v1.
	BaseURL string
	// Model is the model identifier the endpoint knows.
	Model string
	// Revision is an immutable revision where the operator can state one. It is
	// recorded and never invented.
	Revision string
	// Credential names where the token lives. A local endpoint may leave it
	// unset.
	Credential CredentialRef
	// EndpointClass is local, hosted or gateway.
	EndpointClass string
	// Dimension is the output dimension expected of every answer. Zero accepts
	// whatever the endpoint returns and records it on the first response.
	Dimension int
	// RawAnswers hands the decoded answer back without refusing a malformed
	// one. It exists for `Probe` and nothing else should set it.
	//
	// A probe's job is to say WHICH way an endpoint is wrong, and it cannot if
	// the adapter turns every malformed answer into one error. Measured on
	// master before this: an endpoint answering a single empty vector reported
	// `fail embeds: the model did not answer an embedding request` -- it
	// answered, over HTTP 200 -- and abandoned the shape, dimension, batch and
	// cancellation checks as unmeasurable. The same stub answering well-formed
	// vectors measured all four, so one malformed field collapsed a report of
	// seven checks to three (stokaro/ptah#2641).
	//
	// A caller that sets this takes on the validation itself. `Probe` does, in
	// `shapeCheck`.
	RawAnswers bool
	// RequestedDimension asks the endpoint for a specific output size where it
	// supports one. Zero omits the field.
	RequestedDimension int
	// MaxBatch is the largest number of inputs per request. Zero sends them one
	// at a time, which is the answer that cannot be wrong.
	MaxBatch int
	// Timeout bounds one request.
	Timeout time.Duration
}

// openAICompatible is an embedding endpoint speaking the OpenAI embeddings
// shape.
type openAICompatible struct {
	options OpenAICompatibleOptions
	client  *http.Client
	host    string
}

// NewOpenAICompatible builds the adapter, refusing a configuration it cannot
// honour rather than discovering it mid-run.
func NewOpenAICompatible(options OpenAICompatibleOptions) (Provider, error) {
	if strings.TrimSpace(options.BaseURL) == "" {
		return nil, fmt.Errorf("embedding provider %q: a base URL is required", options.Name)
	}
	if strings.TrimSpace(options.Model) == "" {
		return nil, fmt.Errorf("embedding provider %q: a model identifier is required", options.Name)
	}
	parsed, err := url.Parse(options.BaseURL)
	if err != nil {
		return nil, fmt.Errorf("embedding provider %q: parse base URL: %w", options.Name, err)
	}
	if parsed.Host == "" {
		return nil, fmt.Errorf("embedding provider %q: base URL %q names no host", options.Name, options.BaseURL)
	}

	client := &http.Client{Timeout: options.Timeout, CheckRedirect: httpguard.SameOrigin}
	return &openAICompatible{options: options, client: client, host: parsed.Host}, nil
}

// Profile describes the endpoint without revealing the credential.
func (p *openAICompatible) Profile() Profile {
	return Profile{
		Name:          p.options.Name,
		Provider:      "openai-compatible",
		EndpointClass: p.options.EndpointClass,
		EndpointHost:  p.host,
		Model:         p.options.Model,
		Revision:      p.options.Revision,
		Dimension:     p.options.Dimension,
		MaxBatch:      p.options.MaxBatch,
		// The reference, never the value.
		CredentialSource: p.options.Credential.String(),
		// Ptah holds the input for the length of the request and does not
		// store it. What the PROVIDER retains is outside Ptah's knowledge and
		// this does not speak for it.
		Retains: false,
	}
}

// embeddingRequest is the wire request.
type embeddingRequest struct {
	Model      string   `json:"model"`
	Input      []string `json:"input"`
	Dimensions int      `json:"dimensions,omitempty"`
}

// embeddingResponse is the wire response, including the error shape a provider
// may return inside a 200.
type embeddingResponse struct {
	Data []struct {
		Index     int             `json:"index"`
		Embedding json.RawMessage `json:"embedding"`
	} `json:"data"`
	Model string `json:"model"`
	// A pointer so an absent `usage` object is distinguishable from one
	// carrying zeros: json.Unmarshal leaves a value struct at zero either way,
	// and the two mean different things to somebody reading a bill.
	Usage *struct {
		PromptTokens int `json:"prompt_tokens"`
		TotalTokens  int `json:"total_tokens"`
	} `json:"usage"`
	Error *modelendpoint.Reported `json:"error"`
}

// Embed asks the endpoint for one vector per input.
//
// There is no fallback here and no retry against another model: a failure is
// returned to the caller, which is the only place a decision about sending
// source content somewhere else may be made, and this build makes none.
func (p *openAICompatible) Embed(ctx context.Context, inputs []string) (Result, error) {
	if len(inputs) == 0 {
		return Result{}, nil
	}
	token, err := p.options.Credential.Resolve()
	if err != nil {
		return Result{}, fmt.Errorf("embedding provider %q: %w", p.options.Name, err)
	}

	body, err := json.Marshal(embeddingRequest{
		Model:      p.options.Model,
		Input:      inputs,
		Dimensions: p.options.RequestedDimension,
	})
	if err != nil {
		return Result{}, fmt.Errorf("embedding provider %q: encode request: %w", p.options.Name, err)
	}

	response, err := p.post(ctx, token, inputs, body, p.answerLimit(len(inputs)))
	if err != nil {
		return Result{}, err
	}
	return p.decode(response, inputs, token)
}

// answerLimit is the most bytes an answer to this many inputs is read up to.
//
// The size of an embedding answer follows from what was asked: one vector per
// input, each as wide as the generation declares. The allowance per component
// covers a number of full precision in an indented document several times over,
// and the fixed part covers everything around the vectors. A width nobody
// declared is taken as one no embedding model reaches.
func (p *openAICompatible) answerLimit(inputs int) int64 {
	const (
		bytesPerComponent = 64
		fixedPart         = 4 << 20
		undeclaredWidth   = 16 << 10
	)
	width := max(p.options.Dimension, p.options.RequestedDimension)
	if width == 0 {
		width = undeclaredWidth
	}
	return fixedPart + int64(inputs)*int64(width)*bytesPerComponent
}

// post sends one request and returns its body, up to limit bytes, mapping the
// transport and status answers onto the error classes a caller acts on. The
// token and the inputs are what the body holds and no error may quote.
func (p *openAICompatible) post(
	ctx context.Context, token string, inputs []string, body []byte, limit int64,
) ([]byte, error) {
	endpoint := strings.TrimSuffix(p.options.BaseURL, "/") + "/embeddings"
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(body))
	if err != nil {
		return nil, fmt.Errorf("embedding provider %q: build request: %w", p.options.Name, err)
	}
	request.Header.Set("Content-Type", "application/json")
	if token != "" {
		request.Header.Set("Authorization", "Bearer "+token)
	}

	response, err := p.client.Do(request)
	if errors.Is(err, context.Canceled) {
		// An operator stopping the run is not an endpoint that could not be
		// reached, and classifying it as one sent them looking at a provider
		// that was answering perfectly well. A DEADLINE is left as unreachable
		// on purpose: `--provider-timeout` expiring is a fact about the
		// endpoint (stokaro/ptah#2649 finding 10).
		return nil, err
	}
	if errors.Is(err, httpguard.ErrRedirect) {
		// The endpoint answered, and what it answered is not an embedding.
		return nil, fmt.Errorf("%w: %w", ErrProvider, errors.Unwrap(err))
	}
	if err != nil {
		return nil, fmt.Errorf("%w: %s: %w", ErrUnreachable, p.host, httpguard.RedactError(err))
	}
	defer func() { _ = response.Body.Close() }()

	switch {
	case response.StatusCode == http.StatusUnauthorized, response.StatusCode == http.StatusForbidden:
		// The provider's own explanation, which this branch is the likeliest to
		// drop. It is the status class where it matters most: 401 and
		// 403 are answered for a wrong key, an expired one, a key without the
		// model, an organization the key does not belong to, and a quota that
		// was cut off -- and a bare "answered 401" sends an operator to check
		// all five (stokaro/ptah#2641 finding 5).
		return nil, fmt.Errorf("%w: %s answered %d: %s",
			ErrUnauthorized, p.host, response.StatusCode, refusalText(response.Body, token, inputs))
	case response.StatusCode >= http.StatusBadRequest:
		return nil, fmt.Errorf("%w: %s answered %d: %s",
			ErrProvider, p.host, response.StatusCode, refusalText(response.Body, token, inputs))
	}

	payload, err := io.ReadAll(modelendpoint.LimitReader(response.Body, "the answer", limit))
	if tooLarge, is := errors.AsType[*modelendpoint.TooLargeError](err); is {
		return nil, fmt.Errorf("%w: %s: %w", ErrInvalidResponse, p.host, tooLarge)
	}
	if err != nil {
		return nil, fmt.Errorf("embedding provider %q: read response: %w", p.options.Name, err)
	}
	return payload, nil
}

// decode turns one response body into vectors in the INPUT order.
//
// The order is rebuilt from each entry's index rather than taken from the
// array's order. A provider is entitled to answer out of order, and a caller
// that trusted the array would attribute vectors to the wrong rows -- which
// produces a corpus that retrieves the wrong documents and looks entirely
// healthy.
//
// The token and the inputs are the ones the request carried, which an error in the
// body may quote.
func (p *openAICompatible) decode(payload []byte, inputs []string, token string) (Result, error) {
	var decoded embeddingResponse
	if err := json.Unmarshal(payload, &decoded); err != nil {
		return Result{}, fmt.Errorf("%w: %s: decode response: %w", ErrInvalidResponse, p.host, err)
	}
	// A provider error inside a nominal success is the case that looks like a
	// working request until the vectors are read.
	if decoded.Error != nil {
		return Result{}, fmt.Errorf("%w: %s: %s", ErrProvider, p.host, oneLine(withoutInputs(modelendpoint.Cut(withoutToken(decoded.Error.Message, token), maxQuotedMessage), inputs)))
	}

	sorted := decoded.Data
	sort.SliceStable(sorted, func(i, j int) bool { return sorted[i].Index < sorted[j].Index })

	result := Result{
		ResolvedModel: withoutToken(decoded.Model, token),
		Vectors:       make([]Vector, 0, len(sorted)),
	}
	for position, entry := range sorted {
		if entry.Index != position {
			return Result{}, fmt.Errorf(
				"%w: %s answered with index %d where %d was expected; the association is not stable",
				ErrInvalidResponse, p.host, entry.Index, position)
		}
		if err := result.appendEmbedding(entry.Embedding); err != nil {
			return Result{}, fmt.Errorf("%w: %s: decode vector %d: %w", ErrInvalidResponse, p.host, position, err)
		}
	}
	if decoded.Usage != nil {
		result.Usage = Usage{
			PromptTokens: decoded.Usage.PromptTokens,
			TotalTokens:  decoded.Usage.TotalTokens,
			Reported:     true,
		}
	}

	// The probe is the one caller that must see a malformed answer rather than
	// an error about one. Everywhere else a refusal here is the point: a vector
	// that failed this check must not reach a target, and `embedverify` cites
	// that guarantee in its own report.
	if p.options.RawAnswers {
		return result, nil
	}
	want := VectorRequirements{Dimension: p.options.Dimension, Cosine: p.options.Cosine}
	if err := ValidateResult(result, len(inputs), want); err != nil {
		return Result{}, fmt.Errorf("%s: %w", p.host, err)
	}
	return result, nil
}

// withoutToken removes the credential from a body before it is quoted.
//
// A provider answering 401 commonly echoes the key it rejected -- OpenAI's own
// body says `Incorrect API key provided: sk-...`, and a self-hosted gateway may
// echo it whole -- so quoting the body is exactly where a credential reaches a
// log, an exit message and a CI transcript. That is the disclosure
// stokaro/ptah#2644 closed at the specification end, and this is the same rule
// at the response end: a key must not appear in output.
//
// Applied to every quoted body rather than to the 401 branch alone. A 400 from
// a gateway that validates the header itself carries the same risk, and so does
// an error object inside a 200: a rule that holds for one status class is one
// somebody has to remember.
//
// The token is taken out as [secretmask.Mask] takes a secret out: a token of
// five characters or more wherever it occurs, and a shorter one where it stands
// as a credential, such as after `Bearer` or as the value of `"api_key"`. A
// token of a character or two taken out of every word of the body would garble
// it and show the token by the gaps.
//
// An empty token removes nothing: a local endpoint that needs no credential
// resolves to the empty string.
func withoutToken(body, token string) string {
	return secretmask.Mask(body, []string{token}, nil, "[redacted]")
}

// refusalText is what the body of a refused request says, for a diagnostic: the
// provider's message out of a JSON document of any layout, or the body itself,
// without the token and the inputs of the request.
func refusalText(body io.Reader, token string, inputs []string) string {
	return oneLine(withoutInputs(modelendpoint.ErrorText(body, []string{token}, func(text string) string {
		return withoutToken(text, token)
	}), inputs))
}

// maxQuotedMessage bounds the message of an error object in an answer, which can
// be as long as the answer, before the inputs are looked for in it. It is as much
// as [modelendpoint.ErrorText] reads of a refusal.
const maxQuotedMessage = 4 << 10

// oneLine keeps a provider's message to one short line for a diagnostic.
func oneLine(message string) string {
	const bound = 200
	return cmp.Or(modelendpoint.OneLine(message, bound), "the provider gave no reason")
}

// appendEmbedding preserves the distinction between zero and null. After
// decoding a numeric array, the only nonnumeric token it can contain is null.
// Checking the original bytes avoids a pointer allocation for every float.
func (r *Result) appendEmbedding(raw json.RawMessage) error {
	var vector Vector
	if len(raw) != 0 {
		if err := json.Unmarshal(raw, &vector); err != nil {
			return err
		}
		if len(vector) > 0 && bytes.Contains(raw, []byte("null")) {
			r.shapeErr = fmt.Errorf("%w: vector %d has a null component", ErrInvalidResponse, len(r.Vectors))
		}
	}
	r.Vectors = append(r.Vectors, vector)
	return nil
}
