package cliobs

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"sync/atomic"

	"ptah.run/internal/dburldisplay"
	"ptah.run/migration/migrator"
)

// freeTextAttributes are the parts of a log record that quote a statement, its
// arguments, an error or the output of a program. Each can repeat the password
// of the address a command opened. The other attributes, such as version,
// table and dialect, are names and keep their values: a password that is a
// common word would take the word out of them. A [dburldisplay.PlannedSQL] keeps
// its words too, whatever its attribute is called.
var freeTextAttributes = []string{slog.MessageKey, "alter", "args", "err", "error", "output", "sql", "statement"}

// handlerOptions are the options of a handler at level whose records have
// their free text passed through redact.
func handlerOptions(level slog.Level, redact func(string) string) *slog.HandlerOptions {
	return &slog.HandlerOptions{
		Level: level,
		ReplaceAttr: func(_ []string, attr slog.Attr) slog.Attr {
			if slices.Contains(freeTextAttributes, attr.Key) {
				attr.Value = redactValue(attr.Value, redact)
			}
			return attr
		},
	}
}

// redactValue is value with the text it writes passed through redact. A value
// that redact leaves as it is keeps its type, so a record with no secret is
// written as it was.
func redactValue(value slog.Value, redact func(string) string) slog.Value {
	value = value.Resolve()
	if value.Kind() == slog.KindString {
		return slog.StringValue(redact(value.String()))
	}
	if value.Kind() != slog.KindAny {
		return value
	}
	switch held := value.Any().(type) {
	case dburldisplay.PlannedSQL:
		return slog.StringValue(string(held))
	case error:
		if text := redact(held.Error()); text != held.Error() {
			return slog.AnyValue(errors.New(text))
		}
	case []any:
		shown := make([]any, len(held))
		for idx, item := range held {
			shown[idx] = item
			if text, ok := item.(string); ok {
				shown[idx] = redact(text)
			}
		}
		return slog.AnyValue(shown)
	}
	return value
}

// recordedRedaction takes the secrets of the addresses opened under ctx out of
// a text, as the error line of the command does.
func recordedRedaction(ctx context.Context) func(string) string {
	return func(text string) string { return dburldisplay.RedactRecordedText(ctx, text) }
}

// defaultRedaction is the redaction of the run in progress, for the records of
// the default logger. That logger is installed before any command runs and is
// written to by package-level slog calls, which carry no context.
var defaultRedaction atomic.Pointer[func(string) string]

// RedactDefaultLogger makes the logger [QuietDefaultLogger] or
// [EnvironmentDefaultLogger] installed take the secrets of the addresses opened
// under ctx out of its records, until restore is called.
func RedactDefaultLogger(ctx context.Context) (restore func()) {
	redact := recordedRedaction(ctx)
	previous := defaultRedaction.Swap(&redact)
	return func() { defaultRedaction.Store(previous) }
}

func redactForDefaultLogger(text string) string {
	if redact := defaultRedaction.Load(); redact != nil {
		return (*redact)(text)
	}
	return text
}

// redactingObserver takes the secrets of the addresses its run opened out of
// the error a span ends with: a trace leaves the process as a log record does,
// and the error of a migration quotes the statement that failed.
type redactingObserver struct {
	migrator.Observer
}

func (o redactingObserver) StartSpan(ctx context.Context, name string, attrs ...migrator.ObservationAttribute) (context.Context, migrator.ObservationSpan) {
	spanCtx, span := o.Observer.StartSpan(ctx, name, attrs...)
	return spanCtx, redactingSpan{ObservationSpan: span, run: ctx}
}

type redactingSpan struct {
	migrator.ObservationSpan
	// run is the context the span was started under, whose recorded addresses
	// its error is redacted by.
	run context.Context
}

func (s redactingSpan) End(err error) {
	s.ObservationSpan.End(dburldisplay.RedactRecordedError(s.run, err))
}
