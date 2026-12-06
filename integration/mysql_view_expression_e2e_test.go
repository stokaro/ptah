//go:build integration

package integration_test

import (
	"fmt"
	"net/url"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlident"
)

// mysqlViewExpressionTables are the tables the views of the expression tests
// read.
const mysqlViewExpressionTables = `CREATE TABLE t (id int PRIMARY KEY, a int, d date, s varchar(20));
CREATE TABLE u (id int PRIMARY KEY, b int);
`

// TestSchemaApplyViewWithARewrittenExpressionConvergesE2E applies views whose
// expressions the server stores in a spelling of its own, then plans the same
// file again: a unary minus over its operand in parentheses
// (stokaro/ptah#7082), a derived table's columns named by the server
// (stokaro/ptah#7085), and COUNT(*), conditions in parentheses, EXTRACT,
// SUBSTRING, CAST and a named window (stokaro/ptah#7059). The comparison
// reads each declaration as its stored form, so the second plan is empty, and
// the views return what the declarations ask. Read as written, each of these
// views is replaced on every apply.
func TestSchemaApplyViewWithARewrittenExpressionConvergesE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_expression")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(mysqlViewExpressionTables+`CREATE SQL SECURITY INVOKER VIEW n1 AS SELECT id, ABS(-3) AS b, -a AS x, 1 - -3 AS m FROM t;
CREATE SQL SECURITY INVOKER VIEW n2 AS SELECT id FROM t WHERE a > -3;
CREATE SQL SECURITY INVOKER VIEW d1 AS SELECT d.c FROM (SELECT 4) AS d (c);
CREATE SQL SECURITY INVOKER VIEW d2 AS SELECT d.c, d.e FROM (SELECT 1 + 2, 'x') d (c, e);
CREATE SQL SECURITY INVOKER VIEW d3 AS SELECT d.c FROM (SELECT id AS k FROM t) AS d (c);
CREATE SQL SECURITY INVOKER VIEW c1 AS SELECT a, COUNT(*) AS n FROM t GROUP BY a HAVING COUNT(*) > 1 AND a > 0;
CREATE SQL SECURITY INVOKER VIEW c2 AS SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5;
CREATE SQL SECURITY INVOKER VIEW c3 AS SELECT id FROM t WHERE a > 1 OR a < 0 AND id < 5;
CREATE SQL SECURITY INVOKER VIEW c4 AS SELECT id FROM t WHERE id IN (SELECT id FROM t WHERE d IS NULL) AND SUBSTRING(CAST(d AS CHAR) FROM 2) <> 'x';
CREATE SQL SECURITY INVOKER VIEW f1 AS SELECT EXTRACT(YEAR FROM d) AS y, TRIM(LEADING 'x' FROM s) AS tr, POSITION('a' IN s) AS po, MID(s, 2, 3) AS m FROM t;
CREATE SQL SECURITY INVOKER VIEW w1 AS SELECT id, ROW_NUMBER() OVER w AS rn FROM t WINDOW w AS (ORDER BY id);
CREATE SQL SECURITY INVOKER VIEW w2 AS SELECT id, RANK() OVER (w ORDER BY id) AS r FROM t WINDOW w AS (PARTITION BY a);
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: environmentWithoutPtahVariables()}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf(
				"INSERT INTO %s.t VALUES (1, 2, '2026-12-06', 'xabc'), (2, 2, NULL, 'b')", database))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT SUM(b + x + m) FROM %[1]s.n1), (SELECT COUNT(*) FROM %[1]s.n2), (SELECT c FROM %[1]s.d1), "+
				"(SELECT CONCAT(c, e) FROM %[1]s.d2), (SELECT SUM(c) FROM %[1]s.d3), (SELECT SUM(n) FROM %[1]s.c1), "+
				"(SELECT COUNT(*) FROM %[1]s.c2), (SELECT COUNT(*) FROM %[1]s.c3), (SELECT COUNT(*) FROM %[1]s.c4), "+
				"(SELECT CONCAT(y, tr, po, m) FROM %[1]s.f1 WHERE y IS NOT NULL), (SELECT MAX(rn) FROM %[1]s.w1), "+
				"(SELECT MAX(r) FROM %[1]s.w2))", database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "10 2 4 3x 3 2 2 2 0 2026abc2abc 2 2")
		})
	}
}

// TestSchemaApplyViewReplacesAnotherRewrittenExpressionE2E applies views
// whose expressions the server rewrites, then a file that asks other values
// in the same shapes: another negative number, a derived table of another
// number, an AND under an OR against an OR grouped under an AND, and a CAST
// to another character set. Each is another query, so the apply replaces the
// views and they return the values of the second file. Read alike, the apply
// would report the schema synced and the views keep the values of the first.
func TestSchemaApplyViewReplacesAnotherRewrittenExpressionE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_expression_change")
			dir := c.TempDir()
			before := filepath.Join(dir, "before.sql")
			c.Assert(os.WriteFile(before, []byte(mysqlViewExpressionTables+`CREATE SQL SECURITY INVOKER VIEW n1 AS SELECT ABS(-3) AS b;
CREATE SQL SECURITY INVOKER VIEW d1 AS SELECT d.c FROM (SELECT 4) AS d (c);
CREATE SQL SECURITY INVOKER VIEW c1 AS SELECT id FROM t WHERE a > 1 OR a < 0 AND id < 5;
CREATE SQL SECURITY INVOKER VIEW s1 AS SELECT CHARSET(CAST(s AS CHAR)) AS cs FROM t;
`), 0o600), qt.IsNil)
			after := filepath.Join(dir, "after.sql")
			c.Assert(os.WriteFile(after, []byte(mysqlViewExpressionTables+`CREATE SQL SECURITY INVOKER VIEW n1 AS SELECT ABS(-4) AS b;
CREATE SQL SECURITY INVOKER VIEW d1 AS SELECT d.c FROM (SELECT 5) AS d (c);
CREATE SQL SECURITY INVOKER VIEW c1 AS SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5;
CREATE SQL SECURITY INVOKER VIEW s1 AS SELECT CHARSET(CAST(s AS CHAR CHARACTER SET latin1)) AS cs FROM t;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: environmentWithoutPtahVariables()}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, -1, NULL, 'x'), (9, 6, NULL, 'y')", database))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT b FROM %[1]s.n1), (SELECT c FROM %[1]s.d1), (SELECT COUNT(*) FROM %[1]s.c1), (SELECT MAX(cs) FROM %[1]s.s1))",
				database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "4 5 1 latin1")
		})
	}
}

// TestSchemaApplyViewOfMixedQualifiersOnAWholeServerConvergesE2E applies, to
// a whole server, views that write a column with its table in one query block
// and without it in another: a correlated subquery beside EXTRACT, a common
// table expression, one named like a table, a named window and a subquery in
// IN (stokaro/ptah#7059). The server stores every column with its table, and
// the comparison reads each bare column as the declared table that holds it,
// so the second plan is empty. The views read back what they declare.
func TestSchemaApplyViewOfMixedQualifiersOnAWholeServerConvergesE2E(t *testing.T) {
	const schemaText = "CREATE DATABASE `%[1]s`;\n" +
		"CREATE TABLE `%[1]s`.t (id int PRIMARY KEY, a int, d date);\n" +
		"CREATE TABLE `%[1]s`.u (id int PRIMARY KEY, b int);\n" +
		"CREATE VIEW `%[1]s`.v1 AS SELECT EXTRACT(YEAR FROM d) AS y, " +
		"(SELECT COUNT(*) FROM t AS t2 WHERE t2.id = t.id) AS n FROM t;\n" +
		"CREATE VIEW `%[1]s`.v2 AS WITH c AS (SELECT id FROM t) SELECT c.id FROM c JOIN t ON t.id = c.id;\n" +
		"CREATE VIEW `%[1]s`.v3 AS WITH u AS (SELECT a FROM t) SELECT t.id, (SELECT MAX(a) FROM u) AS x FROM t;\n" +
		"CREATE VIEW `%[1]s`.v4 AS SELECT id, ROW_NUMBER() OVER w AS rn FROM t WINDOW w AS (ORDER BY id);\n" +
		"CREATE VIEW `%[1]s`.v5 AS SELECT t.id FROM t WHERE a IN (SELECT b FROM u);\n"
	for _, engine := range wholeServerRoutineCalls {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			server := newMySQLServerAccount(c, engine.admin, []string{"app"}, nil)
			parsed, err := url.Parse(server.url)
			c.Assert(err, qt.IsNil)
			for _, privilege := range engine.globals {
				_, err = server.admin.ExecContext(c.Context(),
					fmt.Sprintf("GRANT %s ON *.* TO '%s'@'%%'", privilege, parsed.User.Username()))
				c.Assert(err, qt.IsNil)
			}
			app := server.names["app"]
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(fmt.Sprintf(schemaText, app)), 0o600), qt.IsNil)

			applied, err := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--auto-approve")
			again, againErr := runPtahNativeWithError("schema", "apply", "--db-url", server.url, "--schema-file", schema, "--dry-run")

			c.Assert(err, qt.IsNil, qt.Commentf("%s", applied))
			c.Assert(againErr, qt.IsNil, qt.Commentf("%s", again))
			c.Assert(again, qt.Contains, "Schema is synced", qt.Commentf("%s", again))
			_, err = server.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO `%s`.t VALUES (1, 7, '2026-12-06'), (2, 9, NULL)", app))
			c.Assert(err, qt.IsNil)
			_, err = server.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO `%s`.u VALUES (1, 7)", app))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(server.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT CONCAT(y, n) FROM `%[1]s`.v1 WHERE y IS NOT NULL), (SELECT SUM(id) FROM `%[1]s`.v2), "+
				"(SELECT MAX(x) FROM `%[1]s`.v3), (SELECT MAX(rn) FROM `%[1]s`.v4), (SELECT SUM(id) FROM `%[1]s`.v5))", app,
			)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "20261 3 9 2 1")
		})
	}
}
