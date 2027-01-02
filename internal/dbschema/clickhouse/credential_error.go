package clickhouse

import (
	"context"
	"strings"

	"ptah.run/core/platform"
	"ptah.run/internal/chnamedcollection"
	"ptah.run/internal/chsecret"
	"ptah.run/internal/dburldisplay"
	"ptah.run/internal/secretmask"
	"ptah.run/internal/sensitivesql"
)

// secretError is the failure of a statement that holds secrets: the credentials of
// an integration, such as s3('url', 'key', 'secret'), or the values of a named
// collection. Its message has them taken out. The driver error it wraps does not, so
// it also takes them out of the server's own fields for a reader that reads them
// (see [ptah.run/internal/serverdiag.Redactor]): 24.10 quotes a statement with
// secrets that 26.12 hides.
type secretError struct {
	err error
	// redact takes the secrets out of a text. It is a function, so that the fields
	// of the error hold neither the statement nor a value for a dump to print.
	redact func(text string) string
}

func (e *secretError) Error() string { return e.redact(e.err.Error()) }
func (e *secretError) Unwrap() error { return e.err }

// RedactServerText takes the secrets of the statement out of a text the server
// answered with.
func (e *secretError) RedactServerText(text string) string { return e.redact(text) }

// hidingSecrets returns err with redact applied to its message. It records the same
// rule for the command ctx belongs to, whose own message quotes the statement again.
func hidingSecrets(ctx context.Context, err error, redact func(text string) string) error {
	dburldisplay.RecordErrorRule(ctx, redact)
	return &secretError{err: err, redact: redact}
}

// withoutCredentials returns err, the failure of statement, with the credentials of
// an integration that statement holds taken out of its message.
func withoutCredentials(ctx context.Context, err error, statement string) error {
	if len(chsecret.Values(statement)) == 0 {
		return err
	}
	return hidingSecrets(ctx, err, func(text string) string {
		text = strings.ReplaceAll(text, statement, chsecret.Hide(statement))
		return secretmask.Mask(text, chsecret.Values(statement), nil, chsecret.Hidden)
	})
}

// withoutSecrets is [withoutCredentials] for a statement as it was sent, with the
// values of a named collection written in. A syntax error quotes the rest of the
// statement and cuts it, so a piece of a value goes too.
func withoutSecrets(ctx context.Context, err error, sent chnamedcollection.Expanded) error {
	if len(chnamedcollection.Literals(sent.Text)) == 0 {
		return withoutCredentials(ctx, err, sent.Text)
	}
	marks := sensitivesql.Of(sent.Text, platform.ClickHouse)
	return hidingSecrets(ctx, err, func(text string) string {
		return secretmask.Mask(marks.Text(text), sent.Values, nil, sensitivesql.Mask)
	})
}
