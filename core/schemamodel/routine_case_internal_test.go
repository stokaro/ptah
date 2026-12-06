package schemamodel

// White-box testing required: postgresQuoting and mysqlQuoting are the lexer
// modes the routine case fold and the routine call search read quotes with,
// and they are unexported because nothing outside those two has a use for
// them. The black-box tests show their effect on text; only this test can say
// each mode is the one internal/dialectlexer gives its engine, which keeps the
// two from drifting apart.

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/dialectlexer"
)

func TestPostgresQuoting_IsPostgreSQLsLexerMode(t *testing.T) {
	c := qt.New(t)

	c.Assert(postgresQuoting, qt.DeepEquals, dialectlexer.Options(platform.Postgres))
}

func TestMySQLQuoting_IsMySQLsLexerMode(t *testing.T) {
	c := qt.New(t)

	c.Assert(mysqlQuoting, qt.DeepEquals, dialectlexer.Options(platform.MySQL))
}

func TestOracleQuoting_IsOraclesLexerMode(t *testing.T) {
	c := qt.New(t)

	c.Assert(oracleQuoting, qt.DeepEquals, dialectlexer.Options(platform.Oracle))
}

func TestSQLServerQuoting_IsSQLServersLexerMode(t *testing.T) {
	c := qt.New(t)

	c.Assert(sqlServerQuoting, qt.DeepEquals, dialectlexer.Options(platform.SQLServer))
}
