package goschema_test

import (
	"bytes"
	"log/slog"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/goschema"
	"ptah.run/core/ptaherr"
)

// A refusal reaches the caller as the returned [ptaherr.ParseError] and
// nowhere else. An application that handles the error finds no line of it in
// its own log.
func TestParseSource_RefusesWithoutLogging(t *testing.T) {
	const table = "//ptah:schema:table name=\"t\""
	tests := []struct {
		name, source string
		wantErr      string
	}{
		{name: "Go that does not parse", source: "package x\ntype", wantErr: `parse Go source "x\.go": .*`},
		{name: "an unknown attribute", source: table + " nme=\"x\"", wantErr: `unknown annotation attribute "nme" .*`},
		{name: "a retired attribute", source: "//ptah:schema:matview name=\"s\" body=\"SELECT 1\" refresh_strategy=\"manual\"",
			wantErr: `refresh_strategy on .*`},
		{name: "one attribute in two spellings", source: "//ptah:schema:role name=\"r\" createdb=\"true\" create_db=\"true\"",
			wantErr: `"create_db" and "createdb" .* spell one attribute; write one of them`},
		{name: "a boolean that is none", source: "//ptah:schema:role name=\"r\" login=\"maybe\"", wantErr: `invalid "login" value "maybe" .*`},
		{name: "a target that does not exist", source: "//ptah:schema:view name=\"v\" body=\"SELECT 1\" dialects=\"nosuch\"",
			wantErr: `invalid "dialects" value "nosuch" .*`},
		{name: "a missing attribute", source: "//ptah:schema:enum values=\"a\"", wantErr: `missing required annotation attribute "name" .*`},
		{name: "a bare word that takes a value", source: "//ptah:schema:table name", wantErr: `.*x\.go:3`},
		{name: "a policy strength", source: table + "\n//ptah:schema:rls:policy name=\"p\" as=\"weak\"",
			wantErr: `as on .* must be PERMISSIVE or RESTRICTIVE, got "weak"`},
		{name: "an owner that names nobody", source: "//ptah:schema:view name=\"v\" body=\"SELECT 1\" owner=\" \"", wantErr: `.*owner.*`},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			var logs bytes.Buffer
			previous := slog.Default()
			slog.SetDefault(slog.New(slog.NewTextHandler(&logs, &slog.HandlerOptions{Level: slog.LevelDebug})))
			c.Cleanup(func() { slog.SetDefault(previous) })

			_, err := goschema.ParseSource(noOwners, "x.go", "package x\n\n"+test.source+"\ntype T struct{}\n")

			c.Assert(err, qt.ErrorMatches, test.wantErr)
			var refusal *ptaherr.ParseError
			c.Assert(err, qt.ErrorAs, &refusal)
			c.Assert(logs.String(), qt.Equals, "")
		})
	}
}
