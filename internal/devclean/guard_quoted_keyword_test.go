package devclean_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/catalog"
	"ptah.run/internal/devclean"
)

// A name in quotes that spells a keyword is a name to the server, so the guard
// judges the statement as it judges one with any other name there.
func TestReplayGuard_AQuotedKeywordIsAName_HappyPath(t *testing.T) {
	for _, test := range []struct{ name, dialect, statement string }{
		{name: "a privilege on a table", dialect: "postgres", statement: `GRANT SELECT ON "database" TO reader`},
		{name: "a privilege taken from a table", dialect: "postgres", statement: `REVOKE SELECT ON "schema" FROM reader`},
		{name: "a privilege on a table of CockroachDB", dialect: "cockroachdb", statement: `GRANT SELECT ON "role" TO reader`},
		{name: "a table", dialect: "oracle", statement: `CREATE TABLE "SELECT" (id NUMBER)`},
		{name: "a column", dialect: "oracle", statement: `CREATE TABLE t ("AS" NUMBER, "REFERENCES" NUMBER)`},
		{name: "a pragma in double quotes", dialect: "sqlite", statement: `PRAGMA "foreign_keys" = ON`},
		{name: "a pragma in brackets", dialect: "sqlite", statement: `PRAGMA [legacy_alter_table] = ON`},
		{name: "a pragma in backticks", dialect: "sqlite", statement: "PRAGMA `foreign_keys` = ON"},
		{name: "a pragma as a string", dialect: "sqlite", statement: `PRAGMA 'foreign_keys' = ON`},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := devclean.NewDevReplayGuard(catalog.ServerInfo{Dialect: test.dialect, Schema: "public"}).ValidateStatement(test.statement)

			c.Assert(err, qt.IsNil)
		})
	}
}

// The controls: the same words unquoted are the keywords the guard refuses,
// and quotes around the name of a setting hide nothing.
func TestReplayGuard_AQuotedKeywordIsAName_FailurePath(t *testing.T) {
	for _, test := range []struct{ name, dialect, statement, operation string }{
		{name: "a privilege on a database", dialect: "postgres", statement: `GRANT CONNECT ON DATABASE app TO reader`, operation: "GRANT database or global privilege"},
		{name: "a privilege on a schema", dialect: "postgres", statement: `REVOKE USAGE ON SCHEMA app FROM reader`, operation: "REVOKE database or global privilege"},
		{name: "a table from a query", dialect: "oracle", statement: `CREATE TABLE t AS SELECT 1 AS id FROM dual`, operation: "reference that needs trusted SQL"},
		{name: "a default from a sequence", dialect: "oracle", statement: `CREATE TABLE t (id NUMBER DEFAULT s."NEXTVAL")`, operation: "qualified object outside the dev account"},
		{name: "the role setting", dialect: "postgres", statement: `SET "role" TO 'admin'`, operation: "SET ROLE"},
		{name: "a pragma the file keeps", dialect: "sqlite", statement: `PRAGMA "user_version" = 3`, operation: "state-changing or unsupported PRAGMA"},
		{name: "the role setting of a transaction", dialect: "postgres", statement: `SET LOCAL "role" = 'admin'`, operation: "SET ROLE"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			err := devclean.NewDevReplayGuard(catalog.ServerInfo{Dialect: test.dialect, Schema: "public"}).ValidateStatement(test.statement)

			c.Assert(err, qt.ErrorMatches, test.dialect+` migration replay rejects `+test.operation+` because .*`)
		})
	}
}
