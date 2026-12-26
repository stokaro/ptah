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

// postgresNames is the grammar of an engine that writes ONLY and CONCURRENTLY.
var postgresNames = replay.NameGrammar{Only: true, Concurrently: true}

// The object name follows the kind, whatever the name spells.
func TestObjectNameIndex_HappyPath(t *testing.T) {
	tests := []struct {
		dialect   string
		grammar   replay.NameGrammar
		statement string
		want      []string
	}{
		{dialect: platform.MySQL, statement: "CREATE TABLE IF NOT EXISTS `exists` (id int)", want: []string{"exists"}},
		{dialect: platform.Postgres, statement: `CREATE TABLE if (id int)`, want: []string{"if"}},
		{dialect: platform.Postgres, statement: `CREATE TABLE "only" (id int)`, want: []string{"only"}},
		{dialect: platform.Postgres, statement: `CREATE MATERIALIZED VIEW "view" AS SELECT 1`, want: []string{"view"}},
		{dialect: platform.Postgres, statement: `CREATE FOREIGN TABLE data (id int) SERVER s`, want: []string{"data"}},
		{dialect: platform.Postgres, grammar: postgresNames, statement: `DROP INDEX CONCURRENTLY IF EXISTS app.i`, want: []string{"app", "i"}},
		{dialect: platform.Postgres, grammar: postgresNames, statement: `ALTER TABLE IF EXISTS ONLY app.t ADD c int`, want: []string{"app", "t"}},
		{dialect: platform.ClickHouse, statement: `CREATE TABLE only AS app.t`, want: []string{"only"}},
		{dialect: platform.ClickHouse, statement: `CREATE MATERIALIZED VIEW IF NOT EXISTS concurrently TO app.t AS SELECT 1`, want: []string{"concurrently"}},
	}

	for _, test := range tests {
		t.Run(test.dialect+"/"+test.statement, func(t *testing.T) {
			c := qt.New(t)
			tokens := replay.Tokens(test.statement, dialectlexer.Options(test.dialect))
			got, _ := replay.QualifiedIdentifierAt(tokens, nameIndexOf(test.grammar, tokens))
			c.Assert(got, qt.DeepEquals, test.want)
		})
	}
}

// nameIndexOf is the index of the object name of tokens, as grammar reads it.
func nameIndexOf(grammar replay.NameGrammar, tokens []lexer.Token) int {
	return grammar.ObjectNameIndex(tokens, replay.StatementObjectKindIndex(tokens))
}

// MERGE is not reserved in MySQL or PostgreSQL, so a common table expression
// or a column of SEARCH and CYCLE can be named merge. A column of those
// clauses can also be named like one of their words; PostgreSQL 16.16 takes
// set, by and cycle. The word after such a column begins the statement.
func TestLeadingCTEExecutableTokens_ReadsTheStatementPastAName(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      string
	}{
		{name: "a plain statement", statement: "WITH a AS (SELECT 1) DELETE FROM t", want: "DELETE"},
		{name: "a MERGE", statement: "WITH a AS (SELECT 1) MERGE INTO t USING a ON true", want: "MERGE"},
		{name: "a later expression named merge", statement: "WITH a AS (SELECT 1), merge AS (SELECT 2) DELETE FROM t", want: "DELETE"},
		{name: "a later expression named merge with columns", statement: "WITH a AS (SELECT 1), merge (x) AS (SELECT 2) UPDATE t SET a = 1", want: "UPDATE"},
		{
			name:      "a CYCLE column named merge",
			statement: "WITH RECURSIVE a (id) AS (SELECT 1) CYCLE id SET merge USING path SELECT * FROM a",
			want:      "SELECT",
		},
		{
			name:      "a CYCLE path column named cycle",
			statement: "WITH RECURSIVE a (id) AS (SELECT 1) CYCLE id SET seen USING cycle SELECT * INTO other.t FROM a",
			want:      "SELECT",
		},
		{
			name:      "a CYCLE with values and a list of columns",
			statement: "WITH RECURSIVE a (id, set) AS (SELECT 1, 2) CYCLE id, set SET merge TO 'y' DEFAULT 'n' USING by DELETE FROM a",
			want:      "DELETE",
		},
		{
			name:      "a SEARCH column named set",
			statement: "WITH RECURSIVE a (id) AS (SELECT 1) SEARCH DEPTH FIRST BY id SET set SELECT * INTO other.t FROM a",
			want:      "SELECT",
		},
		{
			name:      "a SEARCH before a CYCLE",
			statement: "WITH RECURSIVE a (id) AS (SELECT 1) SEARCH BREADTH FIRST BY by SET merge CYCLE id SET cycle USING set SELECT * FROM a",
			want:      "SELECT",
		},
		{
			name:      "a MariaDB CYCLE with RESTRICT",
			statement: "WITH RECURSIVE a (id) AS (SELECT 1) CYCLE id RESTRICT SELECT * FROM a",
			want:      "SELECT",
		},
		{
			name:      "an expression named search",
			statement: "WITH a AS (SELECT 1), search AS (SELECT 2) DELETE FROM t",
			want:      "DELETE",
		},
		{
			name:      "a clause cut short",
			statement: "WITH a AS (SELECT 1) SEARCH DEPTH",
			want:      "WITH",
		},
		{
			name:      "a CYCLE without its USING",
			statement: "WITH a AS (SELECT 1) CYCLE id SET seen",
			want:      "WITH",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			tokens := replay.LeadingCTEExecutableTokens(replay.Tokens(test.statement, lexer.Options{}))

			c.Assert(tokens[0].Value, qt.Equals, test.want)
		})
	}
}

// A quoted name is never a keyword, so an index named "on" does not stand in
// for the ON before its table.
func TestMutationTargets_ReadsPastAQuotedKeyword(t *testing.T) {
	tests := []struct {
		name      string
		statement string
		want      [][]string
	}{
		{name: "drop an index named on", statement: `DROP INDEX "on" ON other.t`, want: [][]string{{"other", "t"}}},
		{name: "create an index named on", statement: `CREATE INDEX "on" ON other.t (a)`, want: [][]string{{"other", "t"}}},
		{name: "insert after a quoted word", statement: `INSERT "into" INTO other.t VALUES (1)`, want: [][]string{{"other", "t"}}},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			targets := replay.MutationTargets(replay.Tokens(test.statement, lexer.Options{}))

			c.Assert(targets, qt.DeepEquals, test.want)
		})
	}
}

// ONLY and CONCURRENTLY stand before a name in the grammar that has them, and
// are the name in one that does not.
func TestMutationTargets_ReadsAModifierOnlyWhereTheGrammarHasIt(t *testing.T) {
	only, concurrently, app := [][]string{{"only"}}, [][]string{{"concurrently"}}, [][]string{{"app", "t"}}
	tests := []struct {
		name      string
		grammar   replay.NameGrammar
		statement string
		want      [][]string
	}{
		{name: "create", statement: "CREATE TABLE only (id Int32)", want: only},
		{name: "alter", statement: "ALTER TABLE only ADD c Int32", want: only},
		{name: "drop", statement: "DROP VIEW concurrently SYNC", want: concurrently},
		{name: "index on a table", statement: "CREATE INDEX i ON concurrently (a)", want: concurrently},
		{name: "insert", statement: "INSERT INTO only SELECT 1", want: only},
		{name: "update", statement: "UPDATE only SET a = 1", want: only},
		{name: "delete", statement: "DELETE FROM only WHERE 1", want: only},
		{name: "truncate", statement: "TRUNCATE only", want: only},
		{name: "optimize", statement: "OPTIMIZE TABLE only FINAL", want: only},
		{name: "alter only a table", grammar: postgresNames, statement: "ALTER TABLE ONLY app.t ADD c int", want: app},
		{name: "update only", grammar: postgresNames, statement: "UPDATE ONLY app.t SET a = 1", want: app},
		{name: "delete only", grammar: postgresNames, statement: "DELETE FROM ONLY app.t", want: app},
		{name: "truncate only", grammar: postgresNames, statement: "TRUNCATE TABLE ONLY app.t", want: app},
		{name: "index built concurrently", grammar: postgresNames, statement: "CREATE INDEX CONCURRENTLY i ON ONLY app.t (a)", want: app},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)

			targets := test.grammar.MutationTargets(replay.Tokens(test.statement, lexer.Options{}))

			c.Assert(targets, qt.DeepEquals, test.want)
		})
	}
}
