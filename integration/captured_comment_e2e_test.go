//go:build integration

package integration_test

import (
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"
)

// TestSchemaApplyReadsWhatPsqlReadsE2E applies schema files psql runs as they
// are and reads the result back from PostgreSQL. A view with a column list has
// the declared names, whatever its select list looks like, and a policy whose
// expression ends in a line comment is created and changed. A second apply
// plans nothing, so what the server holds is what the file declares.
func TestSchemaApplyReadsWhatPsqlReadsE2E(t *testing.T) {
	const (
		table   = "CREATE TABLE t (a int, b int, x int);\n"
		columns = "SELECT string_agg(attname, ',' ORDER BY attnum) FROM pg_attribute WHERE attrelid = 'v'::regclass AND attnum > 0"
		policy  = "SELECT polname || ' ' || pg_get_expr(polqual, polrelid) FROM pg_policy"
	)
	for _, test := range []struct{ name, held, schema, read, want string }{
		{name: "a set operation", schema: table + "CREATE VIEW v (n) AS SELECT 1 UNION ALL SELECT 2;\n", read: columns, want: "n"},
		{name: "a set operation the server holds already", held: table + "CREATE VIEW v (n) AS SELECT 1 UNION ALL SELECT 2;\n",
			schema: table + "CREATE VIEW v (n) AS SELECT 1 UNION ALL SELECT 2;\n", read: columns, want: "n"},
		{name: "WHERE without FROM", schema: table + "CREATE VIEW v (n) AS SELECT 1 WHERE true;\n", read: columns, want: "n"},
		{name: "IS DISTINCT FROM", schema: table + "CREATE VIEW v (n) AS SELECT a IS DISTINCT FROM b FROM t;\n", read: columns, want: "n"},
		{name: "a comment after each item", schema: table + "CREATE VIEW v (n, m) AS SELECT a, -- first\n b -- second\n FROM t;\n", read: columns, want: "n,m"},
		{name: "a comment before a comma", schema: table + "CREATE VIEW v (n, m) AS SELECT 1 -- first\n, 2;\n", read: columns, want: "n,m"},
		{name: "aliases without AS", schema: table + "CREATE VIEW v (n, m) AS SELECT a foo, b::double precision bar FROM t;\n", read: columns, want: "n,m"},
		{name: "a new policy that ends in a comment",
			schema: "CREATE TABLE notes (id integer PRIMARY KEY, owner text);\nALTER TABLE notes ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY p ON notes FOR SELECT USING (\n  owner = current_user -- only own rows\n);\n",
			read: policy, want: "p (owner = CURRENT_USER)"},
		{name: "a changed policy that ends in a comment",
			held: "CREATE TABLE notes (id integer PRIMARY KEY, owner text);\nALTER TABLE notes ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY p ON notes FOR SELECT USING (true);\n",
			schema: "CREATE TABLE notes (id integer PRIMARY KEY, owner text);\nALTER TABLE notes ENABLE ROW LEVEL SECURITY;\n" +
				"CREATE POLICY p ON notes FOR SELECT USING (\n  owner = current_user -- only own rows\n);\n",
			read: policy, want: "p (owner = CURRENT_USER)"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			url := postgresScratchDevURL(c, "ptah_captured_comment")
			db, err := sql.Open("pgx", url)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() { c.Check(db.Close(), qt.IsNil) })
			_, err = db.ExecContext(c.Context(), test.held)
			c.Assert(err, qt.IsNil)
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(test.schema), 0o600), qt.IsNil)
			apply := []string{"schema", "apply", "--db-url", url, "--schema-file", schema, "--auto-approve"}

			first := runPtahIn(c, apply...)
			second := runPtahIn(c, apply...)

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("%s\n%s", first.Stdout, first.Stderr))
			c.Assert(queryStrings(c, db, test.read), qt.DeepEquals, []string{test.want})
			c.Assert(second.Stdout, qt.Contains, "Schema is synced, no changes to be made.", qt.Commentf("%s\n%s", second.Stdout, second.Stderr))
		})
	}
}
