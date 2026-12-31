package aiprovider

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"time"

	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/httpguard"
	"ptah.run/internal/modelendpoint"
	"ptah.run/internal/secretmask"
)

// Defaults for a provider that states nothing.
const (
	// DefaultTimeout bounds one request. It is generous because a local model
	// loading weights on first use takes tens of seconds -- measured at 9.5s
	// for a three-token answer from a cold 27B on an Apple GPU -- and a limit
	// tuned to a hosted API would report that as a broken endpoint.
	DefaultTimeout = 5 * time.Minute
	// DefaultMaxRetries is how many times a retryable failure is retried.
	DefaultMaxRetries = 2
	// maxAnswerBytes bounds one answer: the body of an answer that arrives
	// whole, and the text and tool calls kept from a stream. The longest answer
	// a model writes is well below it.
	maxAnswerBytes = 16 << 20
)

// Config is one configured endpoint, with its credential already resolved.
//
// The credential arrives resolved rather than as a reference because resolution
// is the configuration layer's job and knowing how to read a keyring is not an
// HTTP client's. It is held in memory for the life of the provider and written
// nowhere.
type Config struct {
	// Profile is the operator's name for this configuration.
	Profile string
	// BaseURL is the endpoint root, with or without a trailing slash. For an
	// OpenAI-compatible provider it usually ends in /v1.
	BaseURL string
	// Model is the model identifier to send.
	Model string
	// APIKey is the resolved credential, empty for an endpoint that needs none
	// -- which a local model server usually does.
	APIKey string
	// Headers are extra headers the operator configured, for a gateway that
	// wants one.
	Headers map[string]string
	// Query are extra query parameters, which is how Azure OpenAI carries its
	// api-version.
	Query map[string]string
	// Timeout bounds one request.
	Timeout time.Duration
	// MaxRetries bounds retries of a retryable failure.
	MaxRetries int
	// HTTPClient is the client to use. A nil value builds one from Timeout.
	HTTPClient *http.Client
	// OnRetry reports a retry delay before the wait starts.
	OnRetry func(time.Duration)
	// Sleep is how a retry waits, injectable so a test does not.
	Sleep func(context.Context, time.Duration) error
}

// withDefaults fills in what the operator left out.
func (c Config) withDefaults() Config {
	if c.Timeout <= 0 {
		c.Timeout = DefaultTimeout
	}
	if c.MaxRetries < 0 {
		c.MaxRetries = 0
	}
	if c.HTTPClient == nil {
		c.HTTPClient = &http.Client{Timeout: c.Timeout, CheckRedirect: httpguard.SameOrigin}
	}
	if c.Sleep == nil {
		c.Sleep = sleepContext
	}
	return c
}

// sleepContext waits, or gives up when the caller does.
func sleepContext(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}

// endpoint joins the base URL with a path and the configured query parameters.
//
// The join tolerates a base with or without a trailing slash and a path with or
// without a leading one, because operators paste both and an endpoint that
// silently becomes `…/v1//chat/completions` is a 404 nobody can read.
func (c Config) endpoint(path string) (string, error) {
	base, err := dburldisplay.ParseURL(strings.TrimSuffix(c.BaseURL, "/"))
	if err != nil {
		return "", fmt.Errorf("invalid base URL: %w", err)
	}
	if base.Scheme == "" || base.Host == "" {
		return "", fmt.Errorf("invalid base URL %q: want a scheme and a host", dburldisplay.FormatText(c.BaseURL))
	}
	base.Path = strings.TrimSuffix(base.Path, "/") + "/" + strings.TrimPrefix(path, "/")
	if len(c.Query) > 0 {
		query := base.Query()
		for name, value := range c.Query {
			query.Set(name, value)
		}
		base.RawQuery = query.Encode()
	}
	return base.String(), nil
}

// call sends one request whose answer is one JSON document. The decode function
// runs once per attempt, so it starts from an empty value each time.
func (c Config) call(
	ctx context.Context,
	method, path string,
	body any,
	auth func(*http.Request),
	decode func(*json.Decoder) error,
) error {
	return c.request(ctx, method, path, body, auth, responseReader{
		accept:  "application/json",
		failure: "the endpoint answered with something this client could not read: ",
		consume: func(r io.Reader) (bool, error) {
			return false, decode(json.NewDecoder(modelendpoint.LimitReader(r, "the endpoint's answer", maxAnswerBytes)))
		},
	})
}

const maxRetryDelay = time.Minute

func (c Config) waitToRetry(ctx context.Context, attempt int, lastErr error) error {
	delay := backoff(attempt, lastErr)
	if delay > maxRetryDelay {
		return fmt.Errorf("%w (Retry-After requested %s, maximum wait %s)", lastErr, delay, maxRetryDelay)
	}
	if c.OnRetry != nil {
		c.OnRetry(delay)
	}
	err := c.Sleep(ctx, delay)
	if errors.Is(err, context.Canceled) {
		return canceledError{profile: c.Profile, cause: err}
	}
	if err != nil {
		return c.wrap(KindTimeout, 0, "waiting to retry: "+err.Error(), err)
	}
	return nil
}

// backoff is how long to wait before one retry.
//
// The provider's own Retry-After wins when it sent one, because a server saying
// how long to wait knows better than a formula. Otherwise it is exponential
// with jitter, so two Ptah sessions that started together do not retry
// together.
func backoff(attempt int, lastErr error) time.Duration {
	if providerErr, is := errors.AsType[*Error](lastErr); is && providerErr.RetryAfter > 0 {
		return providerErr.RetryAfter
	}
	base := time.Duration(1<<min(attempt, 6)) * 500 * time.Millisecond
	// #nosec G404 -- jitter spreads retries between processes; it guards nothing
	// and an unpredictable one would cost a syscall per retry for no property.
	return base + time.Duration(rand.Int64N(int64(base/2)))
}

// streamCall accepts event streams. The consumer reports whether a fragment
// reached the caller before a failure. It runs once per attempt, so it starts
// from an empty answer each time.
func (c Config) streamCall(
	ctx context.Context,
	method, path string,
	body any,
	auth func(*http.Request),
	consume func(io.Reader) (delivered bool, err error),
) error {
	return c.request(ctx, method, path, body, auth, responseReader{
		accept:  "text/event-stream",
		failure: "the endpoint's stream could not be read: ",
		consume: consume,
	})
}

type responseReader struct {
	accept  string
	failure string
	consume func(io.Reader) (delivered bool, err error)
}

// request must not replay text the caller has already received.
func (c Config) request(ctx context.Context, method, path string, body any, auth func(*http.Request), response responseReader) error {
	var lastErr error
	for attempt := 0; attempt <= c.MaxRetries; attempt++ {
		if attempt > 0 {
			if err := c.waitToRetry(ctx, attempt, lastErr); err != nil {
				return err
			}
		}
		delivered, err := c.attempt(ctx, method, path, body, auth, response)
		if err == nil {
			return nil
		}
		if delivered {
			// Past the point of no return. The caller has seen part of an
			// answer, so this failure is reported rather than retried.
			return err
		}
		lastErr = err
		providerErr, is := errors.AsType[*Error](err)
		if !is || !providerErr.Retryable() {
			return err
		}
	}
	return lastErr
}

func (c Config) attempt(
	ctx context.Context,
	method, path string,
	body any,
	auth func(*http.Request),
	reader responseReader,
) (bool, error) {
	endpoint, err := c.endpoint(path)
	if err != nil {
		return false, c.wrap(KindProvider, 0, err.Error(), err)
	}

	var payload io.Reader
	if body != nil {
		encoded, marshalErr := json.Marshal(body)
		if marshalErr != nil {
			return false, c.wrap(KindProvider, 0, "encode request: "+marshalErr.Error(), marshalErr)
		}
		payload = bytes.NewReader(encoded)
	}

	request, err := http.NewRequestWithContext(ctx, method, endpoint, payload)
	if err != nil {
		return false, c.wrap(KindProvider, 0, err.Error(), err)
	}
	// A streamed answer is server-sent events, and the endpoint is told so
	// rather than left to infer it from the request body.
	request.Header.Set("Accept", reader.accept)
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	for name, value := range c.Headers {
		request.Header.Set(name, value)
	}
	if auth != nil {
		auth(request)
	}

	response, err := c.HTTPClient.Do(request)
	if err != nil {
		return false, c.transportError(err)
	}
	defer response.Body.Close() //nolint:errcheck // the body is drained or abandoned; a close error adds nothing

	if response.StatusCode >= http.StatusBadRequest {
		// The error body is JSON even on a request that asked for a stream, so
		// this is the same classification an ordinary call gets.
		return false, c.statusError(response)
	}

	delivered, err := reader.consume(response.Body)
	if err != nil {
		return delivered, c.readError(response.StatusCode, reader.failure, err)
	}
	return delivered, nil
}

// transportError classifies a failure that produced no HTTP answer. A refused
// redirect is the endpoint's answer and not an outage, so it is not retried.
func (c Config) transportError(err error) error {
	switch {
	case errors.Is(err, httpguard.ErrRedirect):
		return c.wrap(KindProvider, 0, "the endpoint sent the request elsewhere: "+errors.Unwrap(err).Error(), err)
	case errors.Is(err, context.Canceled):
		return canceledError{profile: c.Profile, cause: err}
	case isTimeout(err):
		return c.wrap(KindTimeout, 0, "the endpoint did not answer in time: "+err.Error(), err)
	}
	return c.wrap(KindUnreachable, 0, "the endpoint could not be reached: "+err.Error(), err)
}

// readError classifies a failure to read an answer whose status was a success.
//
// An error the endpoint reported inside the answer is classified already. The
// rest is told apart by who ended the read: the caller, the clock, or an answer
// this client cannot read.
func (c Config) readError(status int, failure string, err error) error {
	if reported, is := errors.AsType[*Error](err); is {
		return reported
	}
	if errors.Is(err, context.Canceled) {
		return canceledError{profile: c.Profile, cause: err}
	}
	if isTimeout(err) {
		return c.wrap(KindTimeout, status, "the endpoint did not finish its answer in time: "+err.Error(), err)
	}
	if tooLarge, is := errors.AsType[*modelendpoint.TooLargeError](err); is {
		return c.wrap(KindMalformedResponse, status, tooLarge.Error(), err)
	}
	return c.wrap(KindMalformedResponse, status, failure+err.Error(), err)
}

// canceledError is a request the caller stopped.
//
// It is not an [Error]: that type says what an endpoint did wrong, and an
// interrupt says nothing about the endpoint. Nothing retries it. The cause
// stays reachable, so errors.Is finds [context.Canceled].
type canceledError struct {
	profile string
	cause   error
}

func (e canceledError) Error() string { return "the request to " + e.profile + " was canceled" }

func (e canceledError) Unwrap() error { return e.cause }

// isTimeout reports an expired deadline, or a net.Error timeout without naming
// the package's concrete types, which vary by transport.
func isTimeout(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	var timeout interface{ Timeout() bool }
	return errors.As(err, &timeout) && timeout.Timeout()
}

// statusError classifies an HTTP failure and keeps the provider's own words,
// with the credential taken out of them.
func (c Config) statusError(response *http.Response) error {
	message := firstNonEmpty(modelendpoint.ErrorText(response.Body, c.secrets(), c.masked),
		"the endpoint answered with an error and no message")
	return &Error{
		Kind:       statusKind(response.StatusCode, message),
		Profile:    c.Profile,
		Model:      c.Model,
		Status:     response.StatusCode,
		Message:    message,
		RetryAfter: retryAfter(response.Header.Get("Retry-After")),
	}
}

// statusKind classifies an HTTP error status. The message decides only for a
// 400, which covers failures a caller acts on in different ways.
func statusKind(status int, message string) ErrorKind {
	switch {
	case status == http.StatusUnauthorized, status == http.StatusForbidden:
		return KindAuth
	case status == http.StatusNotFound:
		// A 404 from a chat endpoint is usually the model, and sometimes the
		// base URL. The message says both rather than guessing, because the two
		// remedies are different and the provider's own text distinguishes them
		// more often than the status does.
		return KindUnknownModel
	case status == http.StatusTooManyRequests:
		return KindRateLimited
	case status == http.StatusRequestEntityTooLarge:
		return KindTooLarge
	case status == http.StatusRequestTimeout, status == http.StatusGatewayTimeout:
		return KindTimeout
	case status >= http.StatusInternalServerError:
		return KindUnavailable
	case status == http.StatusBadRequest:
		return classifyBadRequest(message)
	}
	return KindProvider
}

// statusOverloaded is the status the Messages API uses for an overload. It is
// not a registered one, so net/http has no name for it.
const statusOverloaded = 529

// reportedStatus gives an error that arrives inside a successful answer the
// status the same error has as an answer of its own. The names are the error
// types of the Messages API and the types and codes of the OpenAI API.
var reportedStatus = map[string]int{
	"invalid_request_error":   http.StatusBadRequest,
	"authentication_error":    http.StatusUnauthorized,
	"invalid_api_key":         http.StatusUnauthorized,
	"permission_error":        http.StatusForbidden,
	"not_found_error":         http.StatusNotFound,
	"model_not_found":         http.StatusNotFound,
	"request_too_large":       http.StatusRequestEntityTooLarge,
	"context_length_exceeded": http.StatusRequestEntityTooLarge,
	"rate_limit_error":        http.StatusTooManyRequests,
	"rate_limit_exceeded":     http.StatusTooManyRequests,
	"insufficient_quota":      http.StatusTooManyRequests,
	"api_error":               http.StatusInternalServerError,
	"server_error":            http.StatusInternalServerError,
	"timeout_error":           http.StatusGatewayTimeout,
	"overloaded_error":        statusOverloaded,
}

// reported is the failure an endpoint put inside a successful answer, or nil
// when it reported none.
//
// The code is read before the type, because an endpoint that sends both puts
// the more exact name there. A gateway sends the status it received from
// upstream as the code. An error that states neither stays [KindProvider].
func (c Config) reported(failure *modelendpoint.Reported) error {
	if failure == nil {
		return nil
	}
	message := firstNonEmpty(failure.Message, "the endpoint reported an error without a message")
	kind := KindProvider
	for _, name := range []string{failure.Code, failure.Type} {
		status, known := reportedStatus[name]
		if number, err := strconv.Atoi(name); err == nil && number >= http.StatusBadRequest && number < 600 {
			status, known = number, true
		}
		if known {
			kind = statusKind(status, message)
			break
		}
	}
	return c.wrap(kind, 0, message, nil)
}

// classifyBadRequest reads the provider's own words for the two 400s that mean
// something a caller can act on.
//
// Substring matching, and stated as such: there is no standard code for either
// of these, the wording differs per provider, and a wrong guess here costs a
// less specific message rather than a wrong action.
func classifyBadRequest(message string) ErrorKind {
	lower := strings.ToLower(message)
	switch {
	case strings.Contains(lower, "context length"),
		strings.Contains(lower, "context window"),
		strings.Contains(lower, "context limit"),
		strings.Contains(lower, "prompt is too long"),
		strings.Contains(lower, "too many tokens"),
		strings.Contains(lower, "maximum context"):
		return KindTooLarge
	case strings.Contains(lower, "tool"), strings.Contains(lower, "function call"):
		return KindToolsUnsupported
	case strings.Contains(lower, "model") && (strings.Contains(lower, "not found") ||
		strings.Contains(lower, "unknown model") || strings.Contains(lower, "does not exist") || strings.Contains(lower, "no such model")):
		return KindUnknownModel
	}
	return KindProvider
}

// retryAfter reads the header in both the forms the specification allows.
func retryAfter(value string) time.Duration {
	if value == "" {
		return 0
	}
	if seconds, err := strconv.ParseUint(strings.TrimSpace(value), 10, 64); err == nil || errors.Is(err, strconv.ErrRange) {
		const longest = time.Duration(1<<63 - 1)
		if seconds > uint64(longest/time.Second) {
			return longest
		}
		return time.Duration(seconds) * time.Second
	}
	if stamp, err := http.ParseTime(value); err == nil {
		if delay := time.Until(stamp); delay > 0 {
			return delay
		}
	}
	return 0
}

// secrets is what the operator configured as a credential: the key, and each
// header and query parameter that is one by its name.
func (c Config) secrets() []string {
	secrets := []string{c.APIKey}
	for name, value := range c.Headers {
		if isCredentialHeader(name) || secretmask.IsSecretParameter(name, value) {
			// `Bearer <token>` is quoted with its scheme and without it.
			secrets = append(secrets, value)
			if _, token, found := strings.Cut(value, " "); found {
				secrets = append(secrets, strings.TrimSpace(token))
			}
		}
	}
	for name, value := range c.Query {
		if secretmask.IsSecretParameter(name, value) {
			secrets = append(secrets, value)
		}
	}
	return slices.DeleteFunc(secrets, func(secret string) bool { return secret == "" })
}

// isCredentialHeader reports a header that carries a credential and whose name
// does not say so.
func isCredentialHeader(name string) bool {
	switch http.CanonicalHeaderKey(name) {
	case "Authorization", "Proxy-Authorization", "Cookie":
		return true
	}
	return false
}

// masked takes the configured credentials out of text the endpoint or the
// transport wrote, and the password and the secret parameters of each address
// in it. A provider that refuses a key often quotes it, and a gateway may quote
// the header it was sent.
func (c Config) masked(text string) string {
	return secretmask.Mask(dburldisplay.FormatText(text), c.secrets(), nil, "[redacted]")
}

// wrap builds a provider error for this configuration, with the credential
// taken out of the message.
func (c Config) wrap(kind ErrorKind, status int, message string, err error) error {
	return &Error{
		Kind:    kind,
		Profile: c.Profile,
		Model:   c.Model,
		Status:  status,
		Message: c.masked(message),
		Err:     err,
	}
}
