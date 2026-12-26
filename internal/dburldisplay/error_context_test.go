package dburldisplay_test

import (
	"context"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dburldisplay"
)

func TestRecordedErrorRedactionUsesEveryAddressInOneRun(t *testing.T) {
	c := qt.New(t)
	ctx := dburldisplay.WithErrorRedaction(t.Context())
	dburldisplay.RecordErrorAddress(ctx, "postgres://app:Pa55wordX9@localhost/first")
	dburldisplay.RecordErrorAddress(ctx, "postgres://app:Zq7Kp123@localhost/second")
	cause := errors.New("driver failure")
	err := errors.Join(cause, errors.New("statement: Pa55wordX9 and Zq7Kp123"))

	redacted := dburldisplay.RedactRecordedError(ctx, err)

	c.Assert(redacted.Error(), qt.Not(qt.Contains), "Pa55wordX9")
	c.Assert(redacted.Error(), qt.Not(qt.Contains), "Zq7Kp123")
	c.Assert(redacted, qt.ErrorIs, cause)
	c.Assert(dburldisplay.RedactRecordedError(context.Background(), err), qt.Equals, err)
}

// A server's own text, such as the DETAIL of a refused statement, loses the
// same secrets an error message does, and keeps the rest.
func TestRecordedTextRedaction(t *testing.T) {
	ctx := dburldisplay.WithErrorRedaction(t.Context())
	dburldisplay.RecordErrorAddress(ctx, "postgres://app:Pa55wordX9@localhost/first")
	short := dburldisplay.WithErrorRedaction(t.Context())
	dburldisplay.RecordErrorAddress(short, "postgres://app:x@localhost/execute")
	tests := []struct {
		name string
		ctx  context.Context
		text string
		want string
	}{
		{name: "a recorded password", ctx: ctx, text: "Key (secret)=(Pa55wordX9) already exists.", want: "Key (secret)=(***) already exists."},
		{name: "a text that quotes none", ctx: ctx, text: "Key (id)=(1) already exists.", want: "Key (id)=(1) already exists."},
		{name: "a context that records nothing", ctx: t.Context(), text: "Pa55wordX9", want: "Pa55wordX9"},
		{name: "a short password's letters", ctx: short, text: "Key (name)=(execute) already exists.", want: "Key (name)=(execute) already exists."},
		{
			name: "a short password in a quoted address",
			ctx:  short,
			text: "dblink to postgres://app:x@localhost/execute refused",
			want: "dblink to postgres://app:***@localhost/execute refused",
		},
		{name: "a short password after the user and a colon", ctx: short, text: "login app:x refused", want: "login app:*** refused"},
		{name: "a short password after a port", ctx: short, text: "dial localhost:x refused", want: "dial localhost:x refused"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			c.Assert(dburldisplay.RedactRecordedText(test.ctx, test.text), qt.Equals, test.want)
		})
	}
}

// A secret a command records is taken out of a later error as a password is:
// a long one wherever it occurs, a short one only where it stands as a
// credential. A context the command did not give a redaction scope records
// nothing.
func TestRecordedSecretRedaction(t *testing.T) {
	ctx := dburldisplay.WithErrorRedaction(t.Context())
	dburldisplay.RecordErrorSecrets(ctx, []string{"Tok3nValueX9", "abc"})
	tests := []struct {
		name string
		ctx  context.Context
		text string
		want string
	}{
		{name: "a long secret anywhere", ctx: ctx, text: `cannot convert "Tok3nValueX9" to number`, want: `cannot convert "***" to number`},
		{name: "a short secret in a word", ctx: ctx, text: "abcdef", want: "abcdef"},
		{name: "a short secret as a setting", ctx: ctx, text: "password=abc", want: "password=***"},
		{name: "no redaction scope", ctx: t.Context(), text: `cannot convert "Tok3nValueX9" to number`, want: `cannot convert "Tok3nValueX9" to number`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dburldisplay.RecordErrorSecrets(t.Context(), []string{"Tok3nValueX9"})

			got := dburldisplay.RedactRecordedText(test.ctx, test.text)

			c.Assert(got, qt.Equals, test.want)
		})
	}
}

// An address a person typed is hidden in a later error whichever way it was
// given, and an argument that is none leaves the errors as they are.
func TestRecordErrorArguments(t *testing.T) {
	tests := []struct {
		name string
		arg  string
		text string
		want string
	}{
		{name: "a URL", arg: "postgres://bob:s3cr%et/p@ss word@db/app", text: `got "postgres://bob:s3cr%et/p@ss word@db/app"`, want: `got "postgres://bob:***@db/app"`},
		{name: "a flag with its value", arg: "--url=postgres://bob:s3cr@et@db/app", text: "got postgres://bob:s3cr@et@db/app", want: "got postgres://bob:***@db/app"},
		{name: "a shorthand with its value", arg: "-upostgres://bob:s3cr#et@db/app", text: "unknown shorthand flag: 'u' in -upostgres://bob:s3cr#et@db/app", want: "unknown shorthand flag: 'u' in -upostgres://bob:***@db/app"},
		{name: "a DSN as a flag's value", arg: "--url=bob:s3cr/et@tcp(db)/app", text: "got bob:s3cr/et@tcp(db)/app", want: "got bob:***@tcp(db)/app"},
		{name: "a URL without its scheme", arg: "bob:s3cret@db:5432/app", text: "got bob:s3cret@db:5432/app", want: "got bob:***@db:5432/app"},
		{name: "an assignment", arg: "DATABASE_URL=postgres://bob:s3cret@db/app", text: "got DATABASE_URL=postgres://bob:s3cret@db/app", want: "got DATABASE_URL=postgres://bob:***@db/app"},
		{name: "a keyword/value string", arg: "host=db user=bob password=s3cret", text: "got host=db user=bob password=s3cret", want: "got host=db user=bob password=***"},
		{name: "an assignment of a DSN", arg: "DATABASE_URL=bob:s3cr%et/p@ss@tcp(db:3306)/app", text: "got DATABASE_URL=bob:s3cr%et/p@ss@tcp(db:3306)/app", want: "got DATABASE_URL=bob:***@tcp(db:3306)/app"},
		{name: "an assignment of a URL without its scheme", arg: "DATABASE_URL=bob:s3cret@db:5432/app", text: "got bob:s3cret@db:5432/app", want: "got bob:***@db:5432/app"},
		{name: "an assignment as a flag's value", arg: "--var=dsn=bob:s3cret@tcp(db)/app", text: "got dsn=bob:s3cret@tcp(db)/app", want: "got dsn=bob:***@tcp(db)/app"},
		{name: "a DSN glued to a shorthand", arg: "-ubob:s3cr=et@tcp(db)/app?parseTime=true", text: "in -ubob:s3cr=et@tcp(db)/app", want: "in -ubob:***@tcp(db)/app"},
		{name: "a DSN with an assignment's shape in it", arg: "bob:s3cr=et@tcp(db)/app", text: "got bob:s3cr=et@tcp(db)/app", want: "got bob:***@tcp(db)/app"},
		{name: "a registry password with a slash", arg: "oci://bob:s3cr/et@ghcr.io/acme/app", text: "got oci://bob:s3cr/et@ghcr.io/acme/app", want: "got oci://bob:***@ghcr.io/acme/app"},
		{name: "a registry password before a digest", arg: "oci://bob:s3cret@ghcr.io/acme/app@" + digest, text: "got oci://bob:s3cret@ghcr.io/acme/app@" + digest, want: "got oci://bob:***@ghcr.io/acme/app@" + digest},
		{name: "a web address with a path and a token", arg: "https://localhost:5009/a@b/schema.sql?token=s3cret", text: "got /a@b/schema.sql?token=s3cret", want: "got /a@b/schema.sql?token=***"},
		{name: "a database password that starts as a port", arg: "postgres://bob:12/34567@db/app", text: "no database 34567@db/app", want: "no database ***@db/app"},
		{name: "a gRPC password that starts as a port", arg: "grpcs://bob:12/s3cr%et@h/db", text: "got grpcs://bob:12/s3cr%et@h/db", want: "got grpcs://bob:***@h/db"},
		{name: "a password in the address of an image", arg: "docker+postgres://bob:s3cr%et@host/ns/image:tag/dev", text: "got s3cr%et@host", want: "got ***@host"},
		{name: "a database behind a socket", arg: "mysql+unix://bob:12/34567@/run/s.sock", text: "got 12/34567", want: "got ***"},
		{name: "a scheme without its colon", arg: "oci//bob:s3cr%et@ghcr.io/acme", text: "got oci//bob:s3cr%et@ghcr.io/acme", want: "got oci//bob:***@ghcr.io/acme"},
		{name: "an assignment of a word", arg: "key=backend", text: "no backend here", want: "no backend here"},
		{name: "a digest", arg: "app:1.2.30@sha256:0123456789abcdef", text: "no 1.2.30 here", want: "no 1.2.30 here"},
		{name: "an SSH address", arg: "git@github.com:acme/project.git@v1", text: "no acme/project.git here", want: "no acme/project.git here"},
		{name: "a file URL", arg: "file://migrations@2/a:b", text: "no migrations@2/a:b", want: "no migrations@2/a:b"},
		{name: "a flag alone", arg: "--url", text: "no --url", want: "no --url"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := dburldisplay.WithErrorRedaction(t.Context())

			dburldisplay.RecordErrorArguments(ctx, []string{"up", test.arg})

			c.Assert(dburldisplay.RedactRecordedText(ctx, test.text), qt.Equals, test.want)
		})
	}
}

// digest pins an artifact as a registry writes it.
const digest = "sha256:0c2f7a9be1d84c5f0c2f7a9be1d84c5f0c2f7a9be1d84c5f0c2f7a9be1d84c5f"

// The path of an artifact, a file or a web page is no password, so a later
// message that holds a word of it keeps the word.
func TestRecordErrorArguments_KeepsAPath(t *testing.T) {
	arguments := []string{
		"oci://localhost:5009/acme/app@" + digest,
		"oci://ghcr.io/acme/app:v1@" + digest,
		"--from=oci://localhost:5009/acme/app:v1@" + digest,
		"localhost:5009/acme/app@" + digest,
		"https://localhost:5009/a@b/schema.sql",
		"https://bob@host/a:b@c/schema.sql",
		"file:///tmp/a:b@c/x.sql",
		"s3://bucket/k:ey@v1",
		"atlas://acme/app:v1@prod",
		"docker+postgres://localhost:5009/acme/app:v1@" + digest + "/dev",
		"--dev-url=docker+mysql://localhost:5009/acme/app:8@1/dev",
		"https://host/schema.sql?contact=me@corp.com",
	}
	for _, argument := range arguments {
		t.Run(argument, func(t *testing.T) {
			c := qt.New(t)
			ctx := dburldisplay.WithErrorRedaction(t.Context())

			dburldisplay.RecordErrorArguments(ctx, []string{"pull", argument})

			for _, text := range []string{"got " + argument, "no such table: acme.orders", "column app:b", "b@c/x.sql and ey@v1 and 5009 for me@corp.com"} {
				c.Assert(dburldisplay.RedactRecordedText(ctx, text), qt.Equals, text)
			}
		})
	}
}
