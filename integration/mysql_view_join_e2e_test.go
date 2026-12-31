//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlident"
)

// TestSchemaApplyViewWithAJoinConvergesE2E applies views that join tables,
// in the spellings a declaration writes, then applies the same file again.
// The server stores each join in a spelling of its own, with parentheses
// around the joins and around each condition, and the comparison reads the
// two alike, so the second apply plans nothing. Read as written, every view
// with a join is replaced on every apply (stokaro/ptah#6757). MySQL also
// stores a comparison in the select list or a WHERE clause in parentheses,
// and v9 and v10 hold one whose columns the comparison would write in the
// other order in an ON condition: ordered in the stored body alone, each is
// replaced on every apply.
func TestSchemaApplyViewWithAJoinConvergesE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			crm, _ := scratch.database(c, "view_join_crm")
			_, err := scratch.admin.ExecContext(c.Context(), "CREATE TABLE `"+crm+"`.accounts (id int PRIMARY KEY, name varchar(20))")
			c.Assert(err, qt.IsNil)
			_, target := scratch.database(c, "view_join")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(`CREATE TABLE t (id int PRIMARY KEY, x int);
CREATE TABLE u (id int PRIMARY KEY, name varchar(20));
CREATE TABLE w (id int PRIMARY KEY);
CREATE SQL SECURITY INVOKER VIEW v1 AS SELECT t.id, a.name FROM t JOIN u a ON a.id = t.id;
CREATE SQL SECURITY INVOKER VIEW v2 AS SELECT t.id FROM t INNER JOIN u AS a ON a.id = t.id AND a.name = 'x';
CREATE SQL SECURITY INVOKER VIEW v3 AS SELECT t.id FROM t LEFT OUTER JOIN u ON u.id = t.id LEFT JOIN w ON w.id = u.id;
CREATE SQL SECURITY INVOKER VIEW v4 AS SELECT t.id FROM t JOIN u ON (u.id = t.id OR u.id = t.x) AND t.x > 1;
CREATE SQL SECURITY INVOKER VIEW v5 AS SELECT t.id FROM t CROSS JOIN u;
CREATE SQL SECURITY INVOKER VIEW v6 AS SELECT t.id FROM t JOIN (u JOIN w ON w.id = u.id) ON u.id = t.id;
CREATE SQL SECURITY INVOKER VIEW v7 AS SELECT t.id FROM t JOIN u ON u.id = t.id WHERE t.x = 1;
CREATE SQL SECURITY INVOKER VIEW v8 AS SELECT t.id, a.name FROM t JOIN `+crm+`.accounts a ON a.id = t.id;
CREATE SQL SECURITY INVOKER VIEW v9 AS SELECT u.id = t.x AS flag FROM t JOIN u ON u.id = t.id;
CREATE SQL SECURITY INVOKER VIEW v10 AS SELECT t.id, u.id = t.x AS flag FROM t LEFT JOIN u ON u.id = t.id WHERE u.id = t.x;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}
			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema,
				"--auto-approve")
			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))

			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema,
				"--dry-run")

			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
		})
	}
}

// TestSchemaApplyViewWithARewrittenJoinConvergesE2E applies views whose joins
// the server stores rewritten, then plans the same file again: a RIGHT JOIN
// stored as the LEFT JOIN with its sides swapped, a USING list stored as the
// ON condition it stands for, and a comma stored as a join. The comparison
// reads each declaration as its stored form, so the second plan is empty and
// each view returns the row the tables hold. Read as written, each of these
// views was replaced on every apply (stokaro/ptah#6775).
func TestSchemaApplyViewWithARewrittenJoinConvergesE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_rewritten_join")
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(`CREATE TABLE t (id int PRIMARY KEY, a int);
CREATE TABLE u (id int PRIMARY KEY, a int, b int);
CREATE TABLE w (id int PRIMARY KEY);
CREATE SQL SECURITY INVOKER VIEW r1 AS SELECT t.id, u.b FROM t RIGHT JOIN u ON u.id = t.id;
CREATE SQL SECURITY INVOKER VIEW r2 AS SELECT x.id FROM t AS x RIGHT OUTER JOIN u AS y ON y.id = x.id;
CREATE SQL SECURITY INVOKER VIEW r3 AS SELECT t.id FROM t JOIN u ON u.id = t.id RIGHT JOIN w ON w.id = u.id;
CREATE SQL SECURITY INVOKER VIEW r4 AS SELECT t.id FROM t RIGHT JOIN u ON u.id = t.id RIGHT JOIN w ON w.id = u.id;
CREATE SQL SECURITY INVOKER VIEW r5 AS SELECT t.id FROM t RIGHT JOIN (u JOIN w ON w.id = u.id) ON u.id = t.id;
CREATE SQL SECURITY INVOKER VIEW u1 AS SELECT t.id, u.b FROM t JOIN u USING (id);
CREATE SQL SECURITY INVOKER VIEW u2 AS SELECT id, b FROM t LEFT JOIN u USING (id, a);
CREATE SQL SECURITY INVOKER VIEW u3 AS SELECT s.id FROM (SELECT id FROM t) s JOIN u USING (id);
CREATE SQL SECURITY INVOKER VIEW c1 AS SELECT t.id, u.b FROM t, u WHERE t.id = u.id;
CREATE SQL SECURITY INVOKER VIEW c2 AS SELECT t.id FROM t, u JOIN w ON w.id = u.id;
CREATE SQL SECURITY INVOKER VIEW c3 AS SELECT t.id FROM t JOIN u ON u.id = t.id, w;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", schema, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, 2)", sqlident.Quote("mysql", name)))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.u VALUES (1, 2, 3)", sqlident.Quote("mysql", name)))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.w VALUES (1)", sqlident.Quote("mysql", name)))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SELECT CONCAT_WS(' ', "+
				"(SELECT COUNT(*) FROM `"+name+"`.r1), (SELECT COUNT(*) FROM `"+name+"`.r2), (SELECT COUNT(*) FROM `"+name+"`.r3), "+
				"(SELECT COUNT(*) FROM `"+name+"`.r4), (SELECT COUNT(*) FROM `"+name+"`.r5), (SELECT COUNT(*) FROM `"+name+"`.u1), "+
				"(SELECT COUNT(*) FROM `"+name+"`.u2), (SELECT COUNT(*) FROM `"+name+"`.u3), (SELECT COUNT(*) FROM `"+name+"`.c1), "+
				"(SELECT COUNT(*) FROM `"+name+"`.c2), (SELECT COUNT(*) FROM `"+name+"`.c3))").Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "1 1 1 1 1 1 1 1 1 1 1")
		})
	}
}

// TestSchemaApplyViewReadsAUsingColumnFromItsRelationE2E applies views that
// read the right relation's column of a LEFT JOIN, then a file declaring the
// same joins with a USING list and the column named without a relation. The
// server reads such a column from the left relation, so the second file asks
// other rows and the apply replaces both views: under a LEFT JOIN the right
// relation's column is NULL where it has no row. Without the qualifier the
// comparison keeps, the two read alike, the apply reports the schema synced
// and the views keep returning the rows of the first file.
func TestSchemaApplyViewReadsAUsingColumnFromItsRelationE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_using_column")
			const tables = "CREATE TABLE t (id int PRIMARY KEY, a int);\nCREATE TABLE u (id int PRIMARY KEY, b int);\n"
			dir := c.TempDir()
			right := filepath.Join(dir, "right.sql")
			c.Assert(os.WriteFile(right, []byte(tables+`CREATE SQL SECURITY INVOKER VIEW w AS SELECT u.id AS id FROM t LEFT JOIN u ON t.id = u.id;
CREATE SQL SECURITY INVOKER VIEW v AS SELECT t.a FROM t LEFT JOIN u ON t.id = u.id WHERE u.id IS NULL;
`), 0o600), qt.IsNil)
			using := filepath.Join(dir, "using.sql")
			c.Assert(os.WriteFile(using, []byte(tables+`CREATE SQL SECURITY INVOKER VIEW w AS SELECT id FROM t LEFT JOIN u USING (id);
CREATE SQL SECURITY INVOKER VIEW v AS SELECT t.a FROM t LEFT JOIN u USING (id) WHERE id IS NULL;
`), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", right, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", using, "--auto-approve")
			again := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", using, "--dry-run")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, 2), (2, 3)", database))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.u VALUES (1, 4)", database))
			c.Assert(err, qt.IsNil)
			var rows string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf(
				"SELECT CONCAT_WS(' ', (SELECT COUNT(id) FROM %[1]s.w), (SELECT COUNT(*) FROM %[1]s.v))", database,
			)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, "2 0")
		})
	}
}

// TestSchemaApplyViewReadsAnAliasNamedForAUsingColumnE2E applies a view that
// groups by the left relation's column of a USING list, then a file whose
// select list names another expression after that column and groups by the
// name. Both servers read such a GROUP BY as the alias, so the second file
// asks other rows and the apply replaces the view. Qualified as the column,
// the two read alike, the apply reports the schema synced and the view keeps
// one row per row of t.
func TestSchemaApplyViewReadsAnAliasNamedForAUsingColumnE2E(t *testing.T) {
	for _, engine := range mysqlDevServerEngines {
		t.Run(engine.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, engine.admin)
			name, target := scratch.database(c, "view_using_alias")
			const tables = "CREATE TABLE t (id int PRIMARY KEY, a int);\nCREATE TABLE u (id int PRIMARY KEY, b int);\n"
			dir := c.TempDir()
			column := filepath.Join(dir, "column.sql")
			c.Assert(os.WriteFile(column, []byte(tables+
				"CREATE SQL SECURITY INVOKER VIEW v AS SELECT u.b AS id FROM t LEFT JOIN u USING (id) GROUP BY t.id, u.b;\n"), 0o600), qt.IsNil)
			alias := filepath.Join(dir, "alias.sql")
			c.Assert(os.WriteFile(alias, []byte(tables+
				"CREATE SQL SECURITY INVOKER VIEW v AS SELECT u.b AS id FROM t LEFT JOIN u USING (id) GROUP BY id, u.b;\n"), 0o600), qt.IsNil)
			options := clirun.Options{Dir: c.TempDir(), Timeout: 2 * time.Minute, Env: clirun.WithoutPtahVariables(os.Environ())}

			first := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", column, "--auto-approve")
			second := clirun.Run(c, clirun.Ptah, options, "schema", "apply", "--db-url", target, "--schema-file", alias, "--auto-approve")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(second.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", second.Stdout, second.Stderr))
			database := sqlident.Quote("mysql", name)
			_, err := scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.t VALUES (1, 0), (2, 0), (3, 0)", database))
			c.Assert(err, qt.IsNil)
			_, err = scratch.admin.ExecContext(c.Context(), fmt.Sprintf("INSERT INTO %s.u VALUES (1, 4)", database))
			c.Assert(err, qt.IsNil)
			var rows int
			c.Assert(scratch.admin.QueryRowContext(c.Context(), fmt.Sprintf("SELECT COUNT(*) FROM %s.v", database)).Scan(&rows), qt.IsNil)
			c.Assert(rows, qt.Equals, 2)
		})
	}
}
