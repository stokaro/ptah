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

// TestMigrationsChangeASQLServerForeignKeyTheServerNamed_HappyPath holds on t
// a disabled foreign key the server named, generates from that database a
// migration that enables it or drops it, and runs the migration up and down
// on a second database whose server named the key otherwise. Each file finds
// the key by its columns rather than by the name read from the first
// database, which fails on the second with error 4917 or 3728, and the
// rollback of the drop adds the key back unnamed, so the server names it
// again (stokaro/ptah#7482).
func TestMigrationsChangeASQLServerForeignKeyTheServerNamed_HappyPath(t *testing.T) {
	disabled := []string{
		"CREATE TABLE dbo.u (id int PRIMARY KEY)",
		"CREATE TABLE dbo.t (id int PRIMARY KEY, u_id int REFERENCES dbo.u (id))",
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ALL",
	}
	tests := []struct {
		name     string
		setup    []string
		document string
		up       []string
		held     []string
		upped    []string
		restored []string
	}{
		{
			name:     "enabled",
			setup:    disabled,
			document: "CREATE TABLE dbo.u (id int PRIMARY KEY);\nCREATE TABLE dbo.t (id int PRIMARY KEY, u_id int REFERENCES dbo.u (id));\n",
			held:     []string{"F 1 1 1"}, upped: []string{"F 1 0 0"}, restored: []string{"F 1 1 1"},
		},
		{
			name:     "dropped",
			setup:    disabled,
			document: "CREATE TABLE dbo.u (id int PRIMARY KEY);\nCREATE TABLE dbo.t (id int PRIMARY KEY, u_id int);\n",
			up:       []string{"--allow-destructive"},
			held:     []string{"F 1 1 1"}, restored: []string{"F 1 1 1"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			source := sqlServerTableOf(c, test.setup...)
			// The table created and dropped first moves the object ids of the
			// second database, which the server's names are made from.
			target := sqlServerTableOf(c, append([]string{"CREATE TABLE dbo.shift (id int)", "DROP TABLE dbo.shift"}, test.setup...)...)
			_, sourceNames := sqlServerServerNamedStates(c, source)
			held, targetNames := sqlServerServerNamedStates(c, target)
			c.Assert(held, qt.DeepEquals, test.held)
			c.Assert(targetNames, qt.Not(qt.DeepEquals), sourceNames)
			document := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(document, []byte(test.document), 0o600), qt.IsNil)
			dir := c.TempDir()
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
				"--schema-file", document, "--migrations-dir", dir)
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, append([]string{"migrations", "up", "--db-url", target, "--migrations-dir", dir}, test.up...)...)
			upped, _ := sqlServerServerNamedStates(c, target)
			synced := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", target, "--to", document)
			down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", target,
				"--migrations-dir", dir, "--target", "0", "--confirm")
			restored, _ := sqlServerServerNamedStates(c, target)

			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(upped, qt.DeepEquals, test.upped)
			c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
			c.Assert(synced.Stdout, qt.Contains, "Schemas are synced")
			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			c.Assert(restored, qt.DeepEquals, test.restored)
		})
	}
}

// TestMigrationsWidenAColumnUnderASQLServerForeignKeyTheServerNamed_HappyPath
// holds a foreign key the server named from t.code to the primary key on
// u.code, generates from that database the migration that widens both columns
// from nvarchar(10) to nvarchar(20), and runs it up on a second database whose
// server named the key otherwise. The server refuses the ALTER COLUMN of
// either column while the key stands, with error 5074, so the file drops the
// key first, found by its columns, and adds it back unnamed after: by the name
// read from the first database the drop fails with error 3728, and added back
// under it the key holds a name no later lookup of server-named keys finds.
// The next comparison pairs the key with the declaration again. The rollback
// narrows the primary key's column, which the server refuses with error 5074
// whatever the key does, so it does not run here (stokaro/ptah#7482).
func TestMigrationsWidenAColumnUnderASQLServerForeignKeyTheServerNamed_HappyPath(t *testing.T) {
	c := qt.New(t)
	setup := []string{
		"CREATE TABLE dbo.u (code nvarchar(10) CONSTRAINT pk_u PRIMARY KEY)",
		"CREATE TABLE dbo.t (id int CONSTRAINT pk_t PRIMARY KEY, code nvarchar(10) REFERENCES dbo.u (code))",
	}
	source := sqlServerTableOf(c, setup...)
	target := sqlServerTableOf(c, append([]string{"CREATE TABLE dbo.shift (id int)", "DROP TABLE dbo.shift"}, setup...)...)
	_, sourceNames := sqlServerServerNamedStates(c, source)
	held, targetNames := sqlServerServerNamedStates(c, target)
	c.Assert(held, qt.DeepEquals, []string{"F 1 0 0"})
	c.Assert(targetNames, qt.Not(qt.DeepEquals), sourceNames)
	document := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte("CREATE TABLE dbo.u (code nvarchar(20) CONSTRAINT pk_u PRIMARY KEY);\n"+
		"CREATE TABLE dbo.t (id int CONSTRAINT pk_t PRIMARY KEY, code nvarchar(20) REFERENCES dbo.u (code));\n"), 0o600), qt.IsNil)
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	upped, _ := sqlServerServerNamedStates(c, target)
	synced := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", target, "--to", document)

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(upped, qt.DeepEquals, []string{"F 1 0 0"})
	var width int
	c.Assert(connectDevDialect(c, target).QueryRowContext(c.Context(),
		"SELECT max_length / 2 FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'code'").Scan(&width), qt.IsNil)
	c.Assert(width, qt.Equals, 20)
	c.Assert(synced.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", synced.Stdout, synced.Stderr))
	c.Assert(synced.Stdout, qt.Contains, "Schemas are synced")
}
