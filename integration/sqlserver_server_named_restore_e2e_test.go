//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerServerNamedChecks lists the CHECKs of dbo.t as
// "<is_system_named> <is_disabled> <is_not_trusted> <definition>", and their
// names apart.
func sqlServerServerNamedChecks(c *qt.C, url string) (states, names []string) {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(is_system_named, ' ', is_disabled, ' ', is_not_trusted, ' ', definition), name
		FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.t') ORDER BY name`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	for rows.Next() {
		var state, name string
		c.Assert(rows.Scan(&state, &name), qt.IsNil)
		states, names = append(states, state), append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return states, names
}

// TestMigrationsDownRestoresASQLServerCheckTheServerNamed_HappyPath holds on t
// a CHECK the server named and holds disabled, generates the migration that
// drops it, or that widens n under it, from that database, and runs the
// migration up and down on a second database. The up file drops the CHECK
// through a lookup the gate does not read, so it runs with
// --allow-destructive. The server names the CHECK
// there otherwise, since a table created after another object gets another
// object id. The down file adds the CHECK back unnamed and disables it by its
// condition, so the second database holds it named by its own server,
// disabled and untrusted. Added back under the name read from the first
// database, as the down file wrote it, the CHECK holds a name the server
// never gave it there, which the server records as chosen by a user
// (stokaro/ptah#7461).
func TestMigrationsDownRestoresASQLServerCheckTheServerNamed_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		document string
	}{
		{
			name:     "dropped",
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int);\n",
		},
		{
			name:     "a column change under it",
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint CHECK (n > 0));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			table := []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0))", "ALTER TABLE dbo.t NOCHECK CONSTRAINT ALL"}
			source := sqlServerTableOf(c, table...)
			target := sqlServerTableOf(c, append([]string{"CREATE TABLE dbo.shift (id int)"}, table...)...)
			_, sourceNames := sqlServerServerNamedChecks(c, source)
			states, targetNames := sqlServerServerNamedChecks(c, target)
			c.Assert(states, qt.DeepEquals, []string{"1 1 1 ([n]>(0))"})
			c.Assert(targetNames, qt.Not(qt.DeepEquals), sourceNames)
			document := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(document, []byte(test.document), 0o600), qt.IsNil)
			dir := c.TempDir()
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
				"--schema-file", document, "--migrations-dir", dir)
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target,
				"--migrations-dir", dir, "--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))

			down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", target,
				"--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			restored, names := sqlServerServerNamedChecks(c, target)
			c.Assert(restored, qt.DeepEquals, []string{"1 1 1 ([n]>(0))"})
			c.Assert(names, qt.Not(qt.DeepEquals), sourceNames)
		})
	}
}
