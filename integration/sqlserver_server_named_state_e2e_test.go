//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerServerNamedStates lists the CHECKs and foreign keys of dbo.t as
// "<kind> <is_system_named> <is_disabled> <is_not_trusted>", and their names
// apart.
func sqlServerServerNamedStates(c *qt.C, url string) (states, names []string) {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(type, ' ', is_system_named, ' ', is_disabled, ' ', is_not_trusted), name FROM (
			SELECT 'C' AS type, is_system_named, is_disabled, is_not_trusted, name
			FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.t')
			UNION ALL
			SELECT 'F', is_system_named, is_disabled, is_not_trusted, name
			FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID(N'dbo.t')
		) AS held ORDER BY type, name`)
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

// TestMigrationsEnableASQLServerCheckTheServerNamed_HappyPath holds on t a
// CHECK the server named and holds disabled, generates from that database the
// migration that enables it, and runs the migration up and down on a second
// database whose server named the CHECK otherwise. The up file finds the
// CHECK by its condition among the disabled or untrusted ones and enables it,
// and the down file finds it among the enabled ones and disables it again. By
// the name read from the first database both fail with error 4917
// (stokaro/ptah#7482).
func TestMigrationsEnableASQLServerCheckTheServerNamed_HappyPath(t *testing.T) {
	c := qt.New(t)
	table := []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0))", "ALTER TABLE dbo.t NOCHECK CONSTRAINT ALL"}
	source := sqlServerTableOf(c, table...)
	target := sqlServerTableOf(c, append([]string{"CREATE TABLE dbo.shift (id int)"}, table...)...)
	_, sourceNames := sqlServerServerNamedStates(c, source)
	held, targetNames := sqlServerServerNamedStates(c, target)
	c.Assert(held, qt.DeepEquals, []string{"C 1 1 1"})
	c.Assert(targetNames, qt.Not(qt.DeepEquals), sourceNames)
	document := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte("CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0));\n"), 0o600), qt.IsNil)
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	upped, uppedNames := sqlServerServerNamedStates(c, target)
	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", target,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(upped, qt.DeepEquals, []string{"C 1 0 0"})
	c.Assert(uppedNames, qt.DeepEquals, targetNames)
	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	restored, names := sqlServerServerNamedStates(c, target)
	c.Assert(restored, qt.DeepEquals, []string{"C 1 1 1"})
	c.Assert(names, qt.DeepEquals, targetNames)
}
