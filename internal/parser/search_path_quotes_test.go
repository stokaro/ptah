package parser_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/parser"
)

// The lexer returns a token for a quote that the document never closes. Such a
// value is refused like any other value that is not a name.
func TestParse_SearchPathWithAnUnclosedQuote_FailurePath(t *testing.T) {
	tests := []struct {
		name string
		sql  string
		want string
	}{
		{name: "single quote alone", sql: `SET search_path = '`, want: `.*unsupported SET search_path value.*`},
		{name: "single quote before a name", sql: `SET search_path = 'app`, want: `.*unsupported SET search_path value.*`},
		{name: "doubled quote at the end", sql: `SET search_path = 'app''`, want: `.*unsupported SET search_path value.*`},
		{name: "double quote alone", sql: `SET search_path = "`, want: `.*unsupported SET search_path value.*`},
		{name: "double quote before a name", sql: `SET search_path = app, "other`, want: `.*unsupported SET search_path value.*`},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			c := qt.New(t)

			statements, err := parser.NewParser(tt.sql, parser.WithDialect("postgres")).Parse()

			c.Assert(err, qt.ErrorMatches, tt.want)
			c.Assert(statements, qt.IsNil)
		})
	}
}
