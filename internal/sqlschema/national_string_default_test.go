package sqlschema_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/sqlschema"
)

// TestReadNationalStringDefault_HappyPath reads a SQL Server default written
// as a Unicode constant, N'x', the form sys.default_constraints holds for an
// NVARCHAR default, as the string it holds. The renderer writes the N back
// beside a Unicode character type (stokaro/ptah#7113). An operator after the
// constant makes the default an expression, kept as written.
func TestReadNationalStringDefault_HappyPath(t *testing.T) {
	tests := []struct {
		name, column, wantDefault, wantExpression string
	}{
		{name: "a Unicode constant", column: "c nvarchar(5) DEFAULT N'日本'", wantDefault: "'日本'"},
		{name: "a doubled quote", column: "c nvarchar(5) DEFAULT N'it''s'", wantDefault: "'it''s'"},
		{name: "beside VARCHAR", column: "c varchar(5) DEFAULT N'x'", wantDefault: "'x'"},
		{name: "an expression", column: "c nvarchar(9) DEFAULT N'a' + N'b'", wantExpression: "N'a' + N'b'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE t ("+test.column+");\n"), platform.SQLServer)

			c.Assert(err, qt.IsNil)
			c.Assert(columnC(database).Default, qt.Equals, test.wantDefault)
			c.Assert(columnC(database).DefaultExpr, qt.Equals, test.wantExpression)
		})
	}
}

// TestReadNationalStringDefault_FailurePath refuses the spellings SQL Server
// 2025 refuses with Msg 128, The name "n" is not permitted in this context: a
// lower-case n, and an N with a space before the quote. A dialect whose
// grammar states no Unicode constant reads the N as a name and refuses the
// quote after it, as it always did.
func TestReadNationalStringDefault_FailurePath(t *testing.T) {
	tests := []struct {
		name, dialect, column string
	}{
		{name: "a lower-case n", dialect: platform.SQLServer, column: "c nvarchar(5) DEFAULT n'x'"},
		{name: "a space before the quote", dialect: platform.SQLServer, column: "c nvarchar(5) DEFAULT N 'x'"},
		{name: "PostgreSQL", dialect: platform.Postgres, column: "c text DEFAULT N'x'"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			database, _, err := sqlschema.Read([]byte("CREATE TABLE t ("+test.column+");\n"), test.dialect)

			c.Assert(err, qt.ErrorMatches, `(?s).*expected ',' or '\)' after table element.*`)
			c.Assert(database.Fields, qt.HasLen, 0)
		})
	}
}
