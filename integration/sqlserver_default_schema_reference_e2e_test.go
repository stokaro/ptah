//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestSchemaApplyResolvesASQLServerKeyIntoTheDefaultSchema_HappyPath applies
// a SQL file that declares u without a schema and references it as dbo.u, from
// a table without a schema and from one in s2. The server creates u in dbo, so
// the key references the declared table: the apply creates both tables and the
// key, and the next plan finds nothing to do. Read without the dialect's
// default schema, the file is refused as referencing an unknown table "dbo.u"
// (stokaro/ptah#7404).
func TestSchemaApplyResolvesASQLServerKeyIntoTheDefaultSchema_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		document string
		keys     string
	}{
		{
			name: "from a table without a schema",
			document: "CREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE c (id int PRIMARY KEY, u_id int REFERENCES dbo.u (id));\n",
			keys: "dbo.c -> dbo.u",
		},
		{
			name: "from a table in another schema",
			document: "CREATE SCHEMA s2;\nGO\nCREATE TABLE u (id int PRIMARY KEY);\n" +
				"CREATE TABLE s2.c (id int PRIMARY KEY, u_id int CONSTRAINT fk_s2 REFERENCES dbo.u (id));\n",
			keys: "s2.c -> dbo.u",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			document := sqlServerSchemaFile(c, test.document)

			applied := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database,
				"--schema-file", document, "--schemas", "dbo,s2", "--auto-approve")
			c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))

			var keys string
			c.Assert(connectDevDialect(c, database).QueryRowContext(c.Context(),
				"SELECT STRING_AGG(OBJECT_SCHEMA_NAME(parent_object_id) + '.' + OBJECT_NAME(parent_object_id) + ' -> ' + "+
					"OBJECT_SCHEMA_NAME(referenced_object_id) + '.' + OBJECT_NAME(referenced_object_id), ',') FROM sys.foreign_keys",
			).Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, test.keys)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document,
				"--schemas", "dbo,s2")
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}
