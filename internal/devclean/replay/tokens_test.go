package replay_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/core/platform"
	"ptah.run/internal/devclean/replay"
	"ptah.run/internal/dialectlexer"
	"ptah.run/internal/lexer"
)

// Every guard decides from the kind of object, so a modifier the reader does
// not pass would turn a refusal off. Each row is a spelling of one of the
// engines with the kind it names.
func TestStatementObjectKindIndex_HappyPath(t *testing.T) {
	tests := []struct {
		dialect   string
		statement string
		want      string
	}{
		{dialect: platform.Postgres, statement: `CREATE TABLE t (id int)`, want: "TABLE"},
		{dialect: platform.Postgres, statement: `CREATE GLOBAL TEMPORARY TABLE t (id int)`, want: "TABLE"},
		{dialect: platform.Postgres, statement: `CREATE UNLOGGED SEQUENCE s`, want: "SEQUENCE"},
		{dialect: platform.Postgres, statement: `CREATE OR REPLACE RECURSIVE VIEW v (n) AS SELECT 1`, want: "VIEW"},
		{dialect: platform.Postgres, statement: `CREATE OR REPLACE TRUSTED PROCEDURAL LANGUAGE l HANDLER h`, want: "LANGUAGE"},
		{dialect: platform.Postgres, statement: `CREATE CONSTRAINT TRIGGER g AFTER INSERT ON t EXECUTE FUNCTION f()`, want: "TRIGGER"},
		{dialect: platform.Postgres, statement: `CREATE UNIQUE INDEX i ON t (id)`, want: "UNIQUE"},
		{dialect: platform.CockroachDB, statement: `CREATE INVERTED INDEX i ON t (tags)`, want: "INDEX"},
		{dialect: platform.CockroachDB, statement: `CREATE VECTOR INDEX i ON t (v)`, want: "INDEX"},
		{dialect: platform.CockroachDB, statement: `ALTER PARTITION p OF TABLE t CONFIGURE ZONE USING num_replicas = 3`, want: "TABLE"},
		{dialect: platform.CockroachDB, statement: `ALTER PARTITION p OF INDEX t@i CONFIGURE ZONE USING num_replicas = 3`, want: "INDEX"},
		{dialect: platform.MySQL, statement: `ALTER ONLINE IGNORE TABLE t ADD c int`, want: "TABLE"},
		{dialect: platform.MySQL, statement: `CREATE OFFLINE INDEX i ON t (id)`, want: "INDEX"},
		{dialect: platform.MySQL, statement: "CREATE DEFINER=`user`@`%` VIEW v AS SELECT 1", want: "VIEW"},
		{dialect: platform.MySQL, statement: "ALTER ALGORITHM = UNDEFINED DEFINER = 'a'@'%' SQL SECURITY DEFINER VIEW v AS SELECT 1", want: "VIEW"},
		{dialect: platform.MySQL, statement: "CREATE DEFINER = CURRENT_USER() TRIGGER g BEFORE INSERT ON t FOR EACH ROW SET @a = 1", want: "TRIGGER"},
		{dialect: platform.MySQL, statement: "CREATE DEFINER = root@$ VIEW v AS SELECT 1", want: "VIEW"},
		{dialect: platform.MySQL, statement: "CREATE DEFINER = root@ VIEW v AS SELECT 1", want: "VIEW"},
		{dialect: platform.MariaDB, statement: "CREATE DEFINER = app@10.0.0.1 AGGREGATE FUNCTION f(x int) RETURNS int RETURN x", want: "FUNCTION"},
		{dialect: platform.SQLServer, statement: `CREATE OR ALTER PROCEDURE p AS SELECT 1`, want: "PROCEDURE"},
		{dialect: platform.SQLServer, statement: `CREATE CLUSTERED COLUMNSTORE INDEX i ON t`, want: "INDEX"},
		{dialect: platform.SQLServer, statement: `CREATE PRIMARY XML INDEX i ON t (x)`, want: "INDEX"},
		{dialect: platform.SQLServer, statement: `ALTER AUTHORIZATION ON DATABASE::d TO u`, want: "DATABASE"},
		{dialect: platform.SQLServer, statement: `ALTER AUTHORIZATION ON AVAILABILITY GROUP::g TO u`, want: "AVAILABILITY"},
		{dialect: platform.ClickHouse, statement: `SHOW CREATE TEMPORARY TABLE t`, want: "TABLE"},
		{dialect: platform.ClickHouse, statement: `CREATE DEFINER = someone SQL SECURITY NONE MATERIALIZED VIEW v AS SELECT 1`, want: "MATERIALIZED"},
		{dialect: platform.ClickHouse, statement: `CREATE DEFINER CURRENT_USER VIEW v AS SELECT 1`, want: "VIEW"},
		{dialect: platform.ClickHouse, statement: `CREATE DEFINER someone SQL SECURITY NONE MATERIALIZED VIEW v AS SELECT 1`, want: "MATERIALIZED"},
		{dialect: platform.ClickHouse, statement: `CREATE HYPOTHETICAL INDEX i ON t (x) TYPE minmax`, want: "INDEX"},
		{dialect: platform.CockroachDB, statement: `CREATE LOGICALLY REPLICATED TABLE t FROM TABLE s ON 'x'`, want: "TABLE"},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			tokens := replay.Tokens(test.statement, dialectlexer.Options(test.dialect))
			got := replay.StatementObjectKindIndex(tokens)
			c.Assert(replay.Keyword(tokens, got), qt.Equals, test.want)
		})
	}
}

// A statement whose word at the grammar position names no kind has none,
// whatever words follow it.
func TestStatementObjectKindIndex_FailurePath(t *testing.T) {
	tests := []struct {
		dialect   string
		statement string
	}{
		{dialect: platform.Postgres, statement: `CREATE POLICY own ON "user" USING (role = 'x')`},
		{dialect: platform.Postgres, statement: `CREATE STATISTICS st ON role, city FROM docs`},
		{dialect: platform.Postgres, statement: `ALTER DEFAULT PRIVILEGES FOR ROLE r IN SCHEMA s GRANT SELECT ON TABLES TO u`},
		{dialect: platform.Postgres, statement: `DROP "table" t`},
		{dialect: platform.MySQL, statement: `DROP TABLES IF EXISTS user`},
		{dialect: platform.SQLServer, statement: `ALTER AUTHORIZATION ON dbo.login TO u`},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			tokens := replay.Tokens(test.statement, dialectlexer.Options(test.dialect))
			c.Assert(replay.StatementObjectKindIndex(tokens), qt.Equals, replay.MutationTargetNotFound)
		})
	}
}

// The object name follows the kind, whatever the name spells.
func TestObjectNameIndex_HappyPath(t *testing.T) {
	tests := []struct {
		dialect   string
		statement string
		want      []string
	}{
		{dialect: platform.MySQL, statement: "CREATE TABLE IF NOT EXISTS `exists` (id int)", want: []string{"exists"}},
		{dialect: platform.Postgres, statement: `CREATE TABLE if (id int)`, want: []string{"if"}},
		{dialect: platform.Postgres, statement: `CREATE TABLE "only" (id int)`, want: []string{"only"}},
		{dialect: platform.Postgres, statement: `CREATE MATERIALIZED VIEW "view" AS SELECT 1`, want: []string{"view"}},
		{dialect: platform.Postgres, statement: `CREATE FOREIGN TABLE data (id int) SERVER s`, want: []string{"data"}},
		{dialect: platform.Postgres, statement: `DROP INDEX CONCURRENTLY IF EXISTS app.i`, want: []string{"app", "i"}},
		{dialect: platform.Postgres, statement: `ALTER TABLE IF EXISTS ONLY app.t ADD c int`, want: []string{"app", "t"}},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			tokens := replay.Tokens(test.statement, dialectlexer.Options(test.dialect))
			got, _ := replay.QualifiedIdentifierAt(tokens, nameIndexOf(tokens))
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// nameIndexOf is the index of the object name of tokens.
func nameIndexOf(tokens []lexer.Token) int {
	return replay.ObjectNameIndex(tokens, replay.StatementObjectKindIndex(tokens))
}
