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
// SUBSTRING, CAST and a named window (stokaro/ptah#7059), and a correlated
// subquery that reads a column only the outer table holds. The comparison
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
			c.Assert(os.WriteFile(schema, []byte(mysqlViewExpressionTables+`CREATE TABLE reports (id int PRIMARY KEY, date date, year int, day int);
CREATE SQL SECURITY INVOKER VIEW report_dates AS SELECT r.id, date, day FROM reports r WHERE year=2 ORDER BY date;
CREATE SQL SECURITY INVOKER VIEW arithmetic AS SELECT id+1 AS m, id*a AS n FROM t WHERE id>=1 AND a<3;
CREATE SQL SECURITY INVOKER VIEW n1 AS SELECT id, ABS(-3) AS b, -a AS x, 1 - -3 AS m FROM t;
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
CREATE SQL SECURITY INVOKER VIEW k1 AS SELECT (SELECT COUNT(*) FROM u WHERE u.b = a) AS n FROM t;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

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
				"(SELECT MAX(r) FROM %[1]s.w2), (SELECT SUM(n) FROM %[1]s.k1))", database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "10 2 4 3x 3 2 2 2 0 2026abc2abc 2 2 0")
		})
	}
}

// TestSchemaApplyViewReplacesAnotherRewrittenExpressionE2E applies views
// whose expressions the server rewrites, then a file that asks other values
// in the same shapes: another negative number, a derived table of another
// number, an AND under an OR against an OR grouped under an AND, a CAST to
// another character set, a derived table with a column list that adds
// another number, whose last operand is not a name the server gave the
// column, and a correlated subquery that reads its own table's column where
// the first file reads the outer table's. Each is another query, so the
// apply replaces the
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
CREATE SQL SECURITY INVOKER VIEW d2 AS SELECT q.c FROM (SELECT a + 1 FROM t) AS q (c);
CREATE SQL SECURITY INVOKER VIEW k1 AS SELECT (SELECT COUNT(*) FROM u WHERE u.b = t.id) AS n FROM t;
`), 0o600), qt.IsNil)
			after := filepath.Join(dir, "after.sql")
			c.Assert(os.WriteFile(after, []byte(mysqlViewExpressionTables+`CREATE SQL SECURITY INVOKER VIEW n1 AS SELECT ABS(-4) AS b;
CREATE SQL SECURITY INVOKER VIEW d1 AS SELECT d.c FROM (SELECT 5) AS d (c);
CREATE SQL SECURITY INVOKER VIEW c1 AS SELECT id FROM t WHERE (a > 1 OR a < 0) AND id < 5;
CREATE SQL SECURITY INVOKER VIEW s1 AS SELECT CHARSET(CAST(s AS CHAR CHARACTER SET latin1)) AS cs FROM t;
CREATE SQL SECURITY INVOKER VIEW d2 AS SELECT q.c FROM (SELECT a + 2 FROM t) AS q (c);
CREATE SQL SECURITY INVOKER VIEW k1 AS SELECT (SELECT COUNT(*) FROM u WHERE u.b = id) AS n FROM t;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, -1, NULL, 'x'), (9, 6, NULL, 'y')", database))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.u VALUES (1, 9), (2, 9), (9, 1)", database))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT b FROM %[1]s.n1), (SELECT c FROM %[1]s.d1), (SELECT COUNT(*) FROM %[1]s.c1), (SELECT MAX(cs) FROM %[1]s.s1), "+
				"(SELECT SUM(c) FROM %[1]s.d2), (SELECT SUM(n) FROM %[1]s.k1))",
				database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "4 5 1 latin1 9 0")
		})
	}
}

// TestSchemaApplyReplacesAViewWhoseSubqueryTableGainsTheColumnE2E applies a
// view whose correlated subquery reads a bare column that only the outer
// table holds, then a file that adds a column of that name to the
// subquery's table and keeps the view as written. The server binds the
// column when it creates the view, so the stored view still reads the outer
// table, while the same declaration created again reads the subquery's own
// column. The apply replaces the view, which then returns what the
// declaration asks, and the plan after it is empty. Read alike, the view
// keeps reading the outer table.
func TestSchemaApplyReplacesAViewWhoseSubqueryTableGainsTheColumnE2E(t *testing.T) {
	const view = "CREATE SQL SECURITY INVOKER VIEW v AS SELECT (SELECT COUNT(*) FROM u WHERE u.k = x) AS n FROM t;\n"
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_column_gained")
			dir := c.TempDir()
			before := filepath.Join(dir, "before.sql")
			c.Assert(os.WriteFile(before, []byte(`CREATE TABLE t (id int PRIMARY KEY, x int);
CREATE TABLE u (id int PRIMARY KEY, k int);
`+view), 0o600), qt.IsNil)
			after := filepath.Join(dir, "after.sql")
			c.Assert(os.WriteFile(after, []byte(`CREATE TABLE t (id int PRIMARY KEY, x int);
CREATE TABLE u (id int PRIMARY KEY, k int, x int);
`+view), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, 5)", database))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.u VALUES (1, 5, 9), (2, 7, 7), (3, 8, 8)", database))
			c.Assert(err, qt.IsNil)
			var count int
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT n FROM %s.v", database)).Scan(&count), qt.IsNil)
			c.Assert(count, qt.Equals, 2)
		})
	}
}

// TestSchemaApplyViewOrderedByASelectListNameE2E applies views that order by
// a column whose name the select list gives another expression, with the
// column's table written, then a file that writes the name alone: a whole
// ORDER BY item, and a window's. The name alone reads the expression in
// ORDER BY on both servers, so the apply replaces that view. In a window's
// ORDER BY MariaDB reads the name too and MySQL reads the column, so only
// MariaDB replaces the window view. The views then return what the second
// file asks, and the plan after the apply is empty, though both servers store
// an ORDER BY item that names a select-list expression as the expression.
// Read alike, the views keep the first file's order. HAVING has no such pair
// on MariaDB, which refuses HAVING k where GROUP BY names the column k and
// HAVING t.k where it does not.
func TestSchemaApplyViewOrderedByASelectListNameE2E(t *testing.T) {
	const tables = "CREATE TABLE t (id int PRIMARY KEY, a int, k int);\n"
	want := map[string]string{"MySQL": "0 1", "MariaDB": "0 3"}
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_select_name")
			dir := c.TempDir()
			before := filepath.Join(dir, "before.sql")
			c.Assert(os.WriteFile(before, []byte(tables+`CREATE SQL SECURITY INVOKER VIEW o1 AS SELECT a AS k FROM t ORDER BY t.k LIMIT 1;
CREATE SQL SECURITY INVOKER VIEW w1 AS SELECT id, a AS k, ROW_NUMBER() OVER (ORDER BY t.k) AS r FROM t;
`), 0o600), qt.IsNil)
			after := filepath.Join(dir, "after.sql")
			c.Assert(os.WriteFile(after, []byte(tables+`CREATE SQL SECURITY INVOKER VIEW o1 AS SELECT a AS k FROM t ORDER BY k LIMIT 1;
CREATE SQL SECURITY INVOKER VIEW w1 AS SELECT id, a AS k, ROW_NUMBER() OVER (ORDER BY k) AS r FROM t;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, 10, 2), (2, 20, 1), (3, 0, 5)", database))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT k FROM %[1]s.o1), (SELECT r FROM %[1]s.w1 WHERE id = 2))",
				database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, want[engine.name])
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

// mysqlUsingAfterJoinTables are the tables the USING views read: b is a
// column of u and w alone, a of t and u.
const mysqlUsingAfterJoinTables = `CREATE TABLE t (id int PRIMARY KEY, a int);
CREATE TABLE u (id int PRIMARY KEY, a int, b int);
CREATE TABLE w (id int PRIMARY KEY, b int, c int);
`

// TestSchemaApplyViewWithAUsingListAfterAJoinConvergesE2E applies views with a
// USING list after another join, and a RIGHT JOIN with a USING list, then
// plans the same file again (stokaro/ptah#7042). The server writes each list
// as an ON condition with the column of the relation on the left that gives
// it, and the comparison reads the declared columns to say which relation that
// is, so the second plan is empty. The views read back the rows their joins
// give.
func TestSchemaApplyViewWithAUsingListAfterAJoinConvergesE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "using_after_join")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(mysqlUsingAfterJoinTables+`CREATE SQL SECURITY INVOKER VIEW j1 AS SELECT t.id FROM t JOIN u USING (id) JOIN w USING (id);
CREATE SQL SECURITY INVOKER VIEW j2 AS SELECT id FROM t LEFT JOIN u USING (id) LEFT JOIN w USING (id);
CREATE SQL SECURITY INVOKER VIEW j3 AS SELECT t.id FROM t JOIN u USING (a) JOIN w USING (b);
CREATE SQL SECURITY INVOKER VIEW j4 AS SELECT t.id FROM t RIGHT JOIN u USING (id) JOIN w USING (id);
CREATE SQL SECURITY INVOKER VIEW j5 AS SELECT id FROM t JOIN u USING (id) RIGHT JOIN w USING (id);
CREATE SQL SECURITY INVOKER VIEW j6 AS SELECT id, b FROM t JOIN u USING (id) JOIN w USING (id, b);
CREATE SQL SECURITY INVOKER VIEW r1 AS SELECT t.id, u.id AS uid FROM t RIGHT JOIN u USING (id);
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			database := sqlident.Quote("mysql", name)
			for _, insert := range []string{
				"INSERT INTO %s.t VALUES (1, 10), (2, 20)",
				"INSERT INTO %s.u VALUES (1, 10, 5), (3, 30, 6)",
				"INSERT INTO %s.w VALUES (1, 5, 0), (4, 6, 0)",
			} {
				_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf(insert, database))
				c.Assert(err, qt.IsNil)
			}
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT CONCAT_WS(' ', "+
				"(SELECT GROUP_CONCAT(id ORDER BY id) FROM %[1]s.j1), (SELECT GROUP_CONCAT(id ORDER BY id) FROM %[1]s.j2), "+
				"(SELECT GROUP_CONCAT(id ORDER BY id) FROM %[1]s.j3), (SELECT COUNT(*) FROM %[1]s.j4), "+
				"(SELECT GROUP_CONCAT(id ORDER BY id) FROM %[1]s.j5), (SELECT GROUP_CONCAT(CONCAT(id, ':', b)) FROM %[1]s.j6), "+
				"(SELECT GROUP_CONCAT(CONCAT(COALESCE(id, '-'), uid) ORDER BY uid) FROM %[1]s.r1))", database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "1 1,2 1 1 1,4 1:5 11,-3")
		})
	}
}

// TestSchemaApplyViewReplacesAUsingListOfAnotherColumnE2E applies a view
// with a USING list after a join, then a file whose list joins another
// column. The apply replaces the view, and it returns the rows of the second
// file. Read alike, the apply would report the schema synced.
func TestSchemaApplyViewReplacesAUsingListOfAnotherColumnE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "using_change")
			dir := c.TempDir()
			before := filepath.Join(dir, "before.sql")
			c.Assert(os.WriteFile(before, []byte(mysqlUsingAfterJoinTables+
				"CREATE SQL SECURITY INVOKER VIEW j1 AS SELECT t.id FROM t LEFT JOIN u USING (id) LEFT JOIN w USING (id) WHERE w.c IS NOT NULL;\n"), 0o600), qt.IsNil)
			after := filepath.Join(dir, "after.sql")
			c.Assert(os.WriteFile(after, []byte(mysqlUsingAfterJoinTables+
				"CREATE SQL SECURITY INVOKER VIEW j1 AS SELECT t.id FROM t LEFT JOIN u USING (id) LEFT JOIN w USING (b) WHERE w.c IS NOT NULL;\n"), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", before, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", after, "--auto-approve")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			database := sqlident.Quote("mysql", name)
			for _, insert := range []string{
				"INSERT INTO %s.t VALUES (1, 10), (2, 20)",
				"INSERT INTO %s.u VALUES (1, 10, 5), (2, 20, 6)",
				"INSERT INTO %s.w VALUES (1, 6, 0), (2, 7, 0)",
			} {
				_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf(insert, database))
				c.Assert(err, qt.IsNil)
			}
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf(
				"SELECT GROUP_CONCAT(id ORDER BY id) FROM %s.j1", database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "2")
		})
	}
}
