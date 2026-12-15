//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// TestMigrationsUpFindsASQLServerServerNamedKeyIntoDboAsAnotherUser_HappyPath
// generates a migration that drops, or enables, a key of s1.t into dbo.u that
// the server named, and runs it up as a login whose default schema app holds
// a table u too. The migration finds the key by its columns and the table it
// references, in a lookup the server resolves when it runs. The command reads
// the schemas it compares and keeps dbo, so the lookup names [dbo].[u] as the
// read does; written as [u], it would resolve app.u for that login, count no
// key, and refuse with "expects 1 foreign key ... finds 0". A read no schema
// list scopes writes dbo.u as u, and
// TestPlannerChangesTheSQLServerSchemaTheLoginResolvesLive_HappyPath runs that
// plan. The drop is destructive, so the run allows it.
func TestMigrationsUpFindsASQLServerServerNamedKeyIntoDboAsAnotherUser_HappyPath(t *testing.T) {
	const declared = "CREATE SCHEMA s1;\nGO\nCREATE SCHEMA app;\nGO\n" +
		"CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY);\n" +
		"CREATE TABLE app.u (id int NOT NULL PRIMARY KEY);\n"
	tests := []struct {
		name     string
		setup    []string
		document string
		want     string
	}{
		{
			name:     "a key the schema drops",
			document: declared + "CREATE TABLE s1.t (id int NOT NULL PRIMARY KEY, a int NULL);\n",
			want:     "0:",
		},
		{
			name:     "a disabled key the schema enables",
			setup:    []string{"ALTER TABLE s1.t NOCHECK CONSTRAINT ALL"},
			document: declared + "CREATE TABLE s1.t (id int NOT NULL PRIMARY KEY, a int NULL REFERENCES dbo.u (id));\n",
			want:     "1:0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			admin := sqlServerTableOf(c, append([]string{
				"CREATE SCHEMA s1",
				"CREATE TABLE dbo.u (id int NOT NULL PRIMARY KEY)",
				"CREATE TABLE s1.t (id int NOT NULL PRIMARY KEY, a int NULL REFERENCES dbo.u (id))",
			}, test.setup...)...)
			login := sqlServerAppLogin(c, admin)
			server := connectDevDialect(c, admin)
			_, err := server.ExecContext(c.Context(), "CREATE TABLE app.u (id int NOT NULL PRIMARY KEY)")
			c.Assert(err, qt.IsNil)
			dir := c.TempDir()

			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", admin,
				"--schema-file", sqlServerSchemaFile(c, test.document), "--migrations-dir", dir)
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", login, "--migrations-dir", dir,
				"--allow-destructive")

			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			var keys string
			c.Assert(server.QueryRowContext(c.Context(),
				"SELECT CONCAT(COUNT(*), ':', SUM(CAST(is_disabled AS int))) FROM sys.foreign_keys "+
					"WHERE referenced_object_id = OBJECT_ID(N'dbo.u')",
			).Scan(&keys), qt.IsNil)
			c.Assert(keys, qt.Equals, test.want)
		})
	}
}
