package aiprovider

import (
	"bufio"
	"errors"
	"io"
	"strings"

	"ptah.run/internal/modelendpoint"
)

// maxSSEEventBytes bounds one event. It is generous because the limit exists to
// stop an endpoint from growing this process without end, not to police a size
// any real answer reaches.
const maxSSEEventBytes = 8 << 20

// eventTooLarge is an event that passed maxSSEEventBytes.
func eventTooLarge() error {
	return &modelendpoint.TooLargeError{What: "one event of the endpoint's stream", Limit: maxSSEEventBytes}
}

// keptBytes counts what a stream leaves in memory, and refuses more of it than
// an answer that arrives whole may have. What a stream sends and nothing keeps,
// such as a keep-alive, costs no memory and is not counted.
type keptBytes int

func (k *keptBytes) add(size int) error {
	*k += keptBytes(size)
	if *k > maxAnswerBytes {
		return &modelendpoint.TooLargeError{What: "the endpoint's answer", Limit: maxAnswerBytes}
	}
	return nil
}

// addCall counts one piece of a tool call. The fixed part stands for the record
// a call takes even when its fields are empty.
func (k *keptBytes) addCall(id, name, arguments string) error {
	const record = 64
	return k.add(record + len(id) + len(name) + len(arguments))
}

// sseEvent is one server-sent event, reduced to what both APIs use.
//
// The specification allows several fields; these two are what a streamed
// completion carries. An event with no data is a keep-alive and is skipped
// rather than delivered, because a consumer that had to recognize those would
// be reimplementing this reader.
type sseEvent struct {
	// Name is the `event:` field, empty when the stream does not send one.
	// OpenAI-compatible endpoints omit it; Anthropic sends one per event.
	Name string
	// Data is the `data:` payload, with continuation lines joined.
	Data string
}

// readSSE calls consume for each event, stopping at the end of the stream.
//
// Buffered per line rather than per read, because an event's payload is a
// complete JSON document and half of one cannot be parsed. The scanner buffer
// is raised past the default: a tool call's arguments arrive in one `data:`
// line on some endpoints, and a schema-shaped argument passes 64 KiB easily.
func readSSE(body io.Reader, consume func(sseEvent) error) error {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 0, 64*1024), maxSSEEventBytes)

	event := sseEvent{}
	data := strings.Builder{}
	for scanner.Scan() {
		line := strings.TrimSuffix(scanner.Text(), "\r")
		if line == "" {
			// A blank line ends an event. One carrying no data is a comment or
			// a keep-alive, and there is nothing to deliver.
			if data.Len() > 0 {
				event.Data = data.String()
				if err := consume(event); err != nil {
					return err
				}
			}
			event = sseEvent{}
			data.Reset()
			continue
		}
		if strings.HasPrefix(line, ":") {
			// A comment. Some endpoints send these as keep-alives.
			continue
		}
		name, value, found := strings.Cut(line, ":")
		if !found {
			continue
		}
		value = strings.TrimPrefix(value, " ")
		switch name {
		case "event":
			event.Name = value
		case "data":
			if data.Len()+len(value) > maxSSEEventBytes {
				return eventTooLarge()
			}
			if data.Len() > 0 {
				// The specification joins several data lines with a newline.
				data.WriteByte('\n')
			}
			data.WriteString(value)
		}
	}
	if err := scanner.Err(); err != nil {
		if errors.Is(err, bufio.ErrTooLong) {
			return eventTooLarge()
		}
		return err
	}
	// A stream that ended without a trailing blank line still has an event.
	if data.Len() > 0 {
		event.Data = data.String()
		return consume(event)
	}
	return nil
}
