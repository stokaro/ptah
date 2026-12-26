package cliobs_test

import (
	"bytes"
	"errors"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/cli/cliobs"
	"ptah.run/internal/dburldisplay"
)

// The text of a record has the password of an address the run opened taken
// out, wherever in the record it stands and whenever the address was opened.
// The names in the record stay, also where one equals the password.
func TestStart_TheLogHidesThePasswordOfAnAddress(t *testing.T) {
	tests := []struct {
		name   string
		format string
		want   []string
	}{
		{name: "text", format: "text", want: []string{
			`msg="connect as ***"`, `error="refused ***"`, `sql="SELECT '***'"`, `args="[*** 7]"`, "table=k9L/x%w", "checksum=ab12",
		}},
		{name: "JSON", format: "json", want: []string{
			`"msg":"connect as ***"`, `"error":"refused ***"`, `"sql":"SELECT '***'"`, `"args":["***",7]`, `"table":"k9L/x%w"`, `"checksum":"ab12"`,
		}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := dburldisplay.WithErrorRedaction(t.Context())
			var out bytes.Buffer
			runtime, err := cliobs.Start(ctx, cliobs.Options{Command: "test", LogFormat: test.format, LogWriter: &out})
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(runtime.Shutdown(t.Context()), qt.IsNil) })
			dburldisplay.RecordErrorAddress(ctx, "postgres://app:"+"k9L%2Fx%25w"+"@db/shop")

			runtime.Logger().Info("connect as k9L/x%w",
				"error", errors.New("refused k9L/x%w"), "sql", "SELECT 'k9L/x%w'", "args", []any{"k9L/x%w", 7},
				"table", "k9L/x%w", "checksum", "ab12")

			for _, want := range test.want {
				c.Assert(out.String(), qt.Contains, want)
			}
		})
	}
}

// A record without a secret is written as a program without the redaction writes
// it, so a statement without arguments keeps its null in a JSON log.
func TestStart_TheLogKeepsAListWithoutASecret(t *testing.T) {
	tests := []struct {
		name string
		args []any
		want string
	}{
		{name: "none", want: `"args":null`},
		{name: "empty", args: make([]any, 0), want: `"args":[]`},
		{name: "values", args: []any{"a", 1, nil}, want: `"args":["a",1,null]`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			ctx := dburldisplay.WithErrorRedaction(t.Context())
			dburldisplay.RecordErrorAddress(ctx, "postgres://bob:s3cr%25et@db/shop")
			var out bytes.Buffer
			runtime, err := cliobs.Start(ctx, cliobs.Options{Command: "test", LogFormat: "json", LogWriter: &out})
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(runtime.Shutdown(t.Context()), qt.IsNil) })

			runtime.Logger().Info("would run", "args", test.args)

			c.Assert(out.String(), qt.Contains, test.want)
		})
	}
}

// A statement that a dry run shows is what its reader decides by, so it keeps a
// name that equals the password of the address.
func TestStart_TheLogKeepsAPlannedStatement(t *testing.T) {
	tests := []struct{ format, want string }{
		{format: "text", want: `sql="CREATE TABLE orders (id INTEGER)"`},
		{format: "json", want: `"sql":"CREATE TABLE orders (id INTEGER)"`},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			ctx := dburldisplay.WithErrorRedaction(t.Context())
			dburldisplay.RecordErrorAddress(ctx, "postgres://orders:orders@db/shop")
			var out bytes.Buffer
			runtime, err := cliobs.Start(ctx, cliobs.Options{Command: "test", LogFormat: test.format, LogWriter: &out})
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(runtime.Shutdown(t.Context()), qt.IsNil) })

			runtime.Logger().Info("would run", "sql", dburldisplay.PlannedStatement(ctx, "CREATE TABLE orders (id INTEGER)"), "error", "no orders")

			c.Assert(out.String(), qt.Contains, test.want)
			c.Assert(out.String(), qt.Contains, "no ***")
		})
	}
}
