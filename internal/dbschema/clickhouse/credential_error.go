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

// credentialError is the failure of a statement that holds the credentials of an
// integration, such as s3('url', 'key', 'secret'). Its message has them taken
// out. The driver error it wraps does not, so it also takes them out of the
// server's own fields for a reader that reads them (see
// [ptah.run/internal/serverdiag.Redactor]): 24.10 quotes a statement with
// secrets that 26.12 hides.
type credentialError struct {
	err       error
	statement string
}

// withoutCredentials returns err, the failure of statement, with the
// credentials of an integration that statement holds taken out of its message.
// It records the same rule for the command ctx belongs to, whose own message
// quotes the statement again.
func withoutCredentials(ctx context.Context, err error, statement string) error {
	if len(chsecret.Values(statement)) == 0 {
		return err
	}
	failure := credentialError{err: err, statement: statement}
	dburldisplay.RecordErrorRule(ctx, failure.RedactServerText)
	return failure
}

func (e credentialError) Error() string { return e.RedactServerText(e.err.Error()) }
func (e credentialError) Unwrap() error { return e.err }

// RedactServerText takes the credentials of the statement out of a text the
// server answered with.
func (e credentialError) RedactServerText(text string) string {
	text = strings.ReplaceAll(text, e.statement, chsecret.Hide(e.statement))
	return secretmask.Mask(text, chsecret.Values(e.statement), nil, chsecret.Hidden)
}

// withoutSecrets is [withoutCredentials] for a statement as it was sent, with
// the values of a named collection written in.
func withoutSecrets(ctx context.Context, err error, sent chnamedcollection.Expanded) error {
	if len(chnamedcollection.Literals(sent.Text)) == 0 {
		return withoutCredentials(ctx, err, sent.Text)
	}
	failure := collectionError{err: err, marks: sensitivesql.Of(sent.Text, platform.ClickHouse), values: sent.Values}
	dburldisplay.RecordErrorRule(ctx, failure.RedactServerText)
	return failure
}

// collectionError is the failure of a statement that holds the values of a named
// collection. Like [credentialError] it takes them out of its message and out
// of the server's own fields. A syntax error quotes the rest of the statement
// and cuts it, so a piece of a value goes too.
type collectionError struct {
	err    error
	marks  sensitivesql.Marks
	values []string
}

func (e collectionError) Error() string { return e.RedactServerText(e.err.Error()) }
func (e collectionError) Unwrap() error { return e.err }

// RedactServerText takes the values of the statement out of a text the server
// answered with.
func (e collectionError) RedactServerText(text string) string {
	return secretmask.Mask(e.marks.Text(text), e.values, nil, sensitivesql.Mask)
}
