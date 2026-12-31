// Package modelendpoint holds what the clients of a model endpoint share: the
// assist client in internal/aiprovider and the embedding client in
// internal/embedprovider.
//
// Both send one credential in a header, both read an answer whose size the
// endpoint decides, and both quote the endpoint's own words when it refuses.
// [Credential] says whether a value can be sent, [LimitReader] ends an answer
// that is too large, and [ErrorText] reads the message out of an error body.
package modelendpoint

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strings"
	"unicode/utf8"
)

// maxErrorBodyBytes bounds what is read from a failed answer, so an endpoint
// that answers with a web page does not become a diagnostic nobody can read.
const maxErrorBodyBytes = 4 << 10

// longestEscape is the most bytes one byte of a secret takes in a quoted
// spelling: JSON writes "&" as \u0026.
const longestEscape = 6

// ErrUnsendable is a credential that an HTTP header cannot carry.
var ErrUnsendable = errors.New("holds a line break or another control character, which an HTTP header cannot carry")

// Credential returns the credential a source holds, without the white space
// around it.
//
// Every editor and every `echo` ends a file with a newline, and a variable
// filled from such a file ends in one too. It is no part of the key. A control
// character that is left inside the value is refused with [ErrUnsendable]: the
// HTTP client would refuse the header before it sends anything, and that reads
// as an endpoint that is not there. The error does not repeat the value.
func Credential(raw string) (string, error) {
	value := strings.TrimSpace(raw)
	for index := range len(value) {
		if char := value[index]; char < ' ' && char != '\t' || char == 0x7f {
			return "", ErrUnsendable
		}
	}
	return value, nil
}

// TooLargeError is an answer that passed the size a client accepts.
type TooLargeError struct {
	// What names what was too large, as the subject of a sentence.
	What string
	// Limit is the size in bytes that was passed.
	Limit int64
}

// Error names what was too large and the limit it passed.
func (e *TooLargeError) Error() string {
	return fmt.Sprintf("%s is larger than %s, the most this client reads", e.What, size(e.Limit))
}

// size renders a byte count in the largest unit that holds it exactly.
func size(bytes int64) string {
	switch {
	case bytes >= 1<<20 && bytes%(1<<20) == 0:
		return fmt.Sprintf("%d MiB", bytes>>20)
	case bytes >= 1<<10 && bytes%(1<<10) == 0:
		return fmt.Sprintf("%d KiB", bytes>>10)
	default:
		return fmt.Sprintf("%d bytes", bytes)
	}
}

// LimitReader reads body up to limit bytes and then fails with a
// [TooLargeError] that names what. A body of exactly limit bytes is read whole.
//
// It differs from [io.LimitReader], which ends early without an error: a JSON
// document cut that way is reported as malformed, and the reader is sent to
// look for a protocol error in an answer that was only too long.
func LimitReader(body io.Reader, what string, limit int64) io.Reader {
	return &limitedReader{body: body, left: limit, failure: &TooLargeError{What: what, Limit: limit}}
}

type limitedReader struct {
	body    io.Reader
	left    int64
	failure *TooLargeError
}

func (l *limitedReader) Read(buffer []byte) (int, error) {
	if len(buffer) == 0 {
		return 0, nil
	}
	// One byte past the limit is asked for, because only a byte that arrives
	// tells an answer that is too large from one that ends at the limit.
	if int64(len(buffer)) > l.left+1 {
		buffer = buffer[:l.left+1]
	}
	read, err := l.body.Read(buffer)
	if int64(read) > l.left {
		read = int(l.left)
		l.left = 0
		return read, l.failure
	}
	l.left -= int64(read)
	return read, err
}

// Reported is the `error` member of an answer: what the endpoint says about a
// failure, whether the answer has an error status or arrived as a success.
type Reported struct {
	// Message is the endpoint's sentence, empty when it sent none.
	Message string
	// Type is the endpoint's class for the failure, such as overloaded_error.
	Type string
	// Code is the endpoint's code: a name such as context_length_exceeded, or
	// the digits of the status a gateway received from upstream.
	Code string
}

// UnmarshalJSON reads the two shapes endpoints send: an object with a message,
// and a bare string. The code can be a number or a string.
func (r *Reported) UnmarshalJSON(raw []byte) error {
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		*r = Reported{Message: text}
		return nil
	}
	var object struct {
		Message string          `json:"message"`
		Type    string          `json:"type"`
		Code    json.RawMessage `json:"code"`
	}
	if err := json.Unmarshal(raw, &object); err != nil {
		return err
	}
	*r = Reported{Message: object.Message, Type: object.Type, Code: string(object.Code)}
	var name string
	if err := json.Unmarshal(object.Code, &name); err == nil {
		r.Code = name
	}
	return nil
}

// ErrorText reads what a failed answer says, up to a few KiB, with the
// credentials taken out by mask.
//
// secrets are the values mask looks for. A body cut at the limit can end inside
// the credential it quotes, and the part that is left is not the text a mask
// looks for. So the read goes past the limit by the longest spelling of a
// secret, and what it read past the limit goes once the secrets are out.
//
// The text is empty when the body is.
func ErrorText(body io.Reader, secrets []string, mask func(string) string) string {
	margin := 0
	for _, secret := range secrets {
		margin = max(margin, len(secret)*longestEscape)
	}
	limit := maxErrorBodyBytes + margin
	read, _ := io.ReadAll(io.LimitReader(body, int64(limit)))
	text := mask(message(read))
	if len(read) == limit && !json.Valid(read) {
		text = strings.ToValidUTF8(text[:max(0, len(text)-margin)], "")
	}
	return text
}

// message extracts the human part of an error body.
//
// The shapes endpoints send are an error object, an error string, a flat
// message or detail, and plain text from a proxy that never got to the
// provider. The raw body is the fallback rather than a generic sentence,
// because it is the only thing that says what happened.
func message(body []byte) string {
	var envelope struct {
		Error   *Reported `json:"error"`
		Message string    `json:"message"`
		Detail  string    `json:"detail"`
	}
	if err := json.Unmarshal(body, &envelope); err == nil {
		if envelope.Error != nil && envelope.Error.Message != "" {
			return envelope.Error.Message
		}
		if envelope.Message != "" {
			return envelope.Message
		}
		if envelope.Detail != "" {
			return envelope.Detail
		}
	}
	return strings.TrimSpace(string(body))
}

// OneLine folds the white space of text into single spaces and cuts it to at
// most limit bytes, at a character boundary, for a diagnostic of one line.
func OneLine(text string, limit int) string {
	line := strings.Join(strings.Fields(text), " ")
	if len(line) <= limit {
		return line
	}
	return Cut(line, limit) + "…"
}

// Cut returns the longest prefix of text that has at most limit bytes and does
// not end inside a character.
func Cut(text string, limit int) string {
	if len(text) <= limit {
		return text
	}
	end := limit
	for end > 0 && limit-end < utf8.UTFMax && !utf8.RuneStart(text[end]) {
		end--
	}
	return text[:end]
}
