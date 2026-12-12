//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerServerNamedTable is t with a primary key and a CHECK the server
// names, after the tables a database creates before it. Each table created
// first moves the object ids the server derives the names from, so two
// databases created with a different count name t's constraints differently.
func sqlServerServerNamedTable(c *qt.C, before int) string {
	c.Helper()
	setup := make([]string, 0, before+1)
	for index := range before {
		setup = append(setup, "CREATE TABLE dbo.pad"+string(rune('a'+index))+" (id int NULL)")
	}
	return sqlServerTableOf(c, append(setup, "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int NOT NULL)")...)
}

// sqlServerServerNamedConstraints answers the names of t's CHECKs and
// primary key, in name order.
func sqlServerServerNamedConstraints(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT name FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.t')
		UNION ALL
		SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.t') AND type = 'PK'
		ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var names []string
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

// TestMigrationsUpDropsSQLServerServerNamedConstraintsElsewhere_HappyPath
// generates, against database a, the migration that drops t's CHECK and moves
// its primary key to m, and applies the file to database b, where the server
// named both constraints otherwise. The file finds each constraint by its
// kind and definition rather than by the name a gave it, so it drops b's.
// Dropped by a's names, the file fails on b with error 3728, "is not a
// constraint" (stokaro/ptah#7378).
func TestMigrationsUpDropsSQLServerServerNamedConstraintsElsewhere_HappyPath(t *testing.T) {
	c := qt.New(t)
	source, target := sqlServerServerNamedTable(c, 0), sqlServerServerNamedTable(c, 2)
	c.Assert(sqlServerServerNamedConstraints(c, target), qt.Not(qt.DeepEquals), sqlServerServerNamedConstraints(c, source))
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL, n int NULL, m int NOT NULL, CONSTRAINT t_pk PRIMARY KEY (m));\n"),
		"--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerServerNamedConstraints(c, target), qt.DeepEquals, []string{"t_pk"})
}

// TestMigrationsUpDropsSQLServerServerNamedConstraintsElsewhere_FailurePath
// applies the migration that drops t's server-named CHECK ([n]>(0)) to a
// database whose t holds a CHECK of another definition. The lookup finds no
// CHECK to drop, so the file fails and names the table and the definition,
// and the database keeps its CHECK. The apply gate still reports the drop
// without --allow-destructive.
func TestMigrationsUpDropsSQLServerServerNamedConstraintsElsewhere_FailurePath(t *testing.T) {
	c := qt.New(t)
	source := sqlServerServerNamedTable(c, 0)
	target := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 1), m int NOT NULL)")
	held := sqlServerServerNamedConstraints(c, target)
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NULL, m int NOT NULL);\n"),
		"--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))

	gated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir)
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")

	c.Assert(gated.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(gated.Stdout+gated.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "table [dbo].[t] has no CHECK constraint ([n]>(0)) with a server-generated name")
	c.Assert(sqlServerServerNamedConstraints(c, target), qt.DeepEquals, held)
}

// TestCompatSchemaApplyDryRunDropsASQLServerServerNamedCheck_HappyPath
// rehearses, with ptah-compat schema apply --dry-run, the plan that drops t's
// server-named CHECK. The target created and dropped two tables before t, so
// the dev database, built from the target's schema, names the CHECK
// otherwise, and the rehearsal finds it by its definition. Dropped by the
// target's name, the rehearsal fails with error 3728 (stokaro/ptah#7433). The
// target keeps its CHECK.
func TestCompatSchemaApplyDryRunDropsASQLServerServerNamedCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := sqlServerTableOf(c, "CREATE TABLE dbo.pada (id int NULL)", "CREATE TABLE dbo.padb (id int NULL)",
		"DROP TABLE dbo.pada", "DROP TABLE dbo.padb",
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int NOT NULL)")
	held := sqlServerServerNamedConstraints(c, target)
	dev := sqlServerTableOf(c)
	document := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(document, []byte("CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int NULL, m int NOT NULL);\n"), 0o600), qt.IsNil)

	rehearsed := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", target,
		"--to", "file://"+filepath.ToSlash(document), "--dev-url", dev, "--dry-run")

	c.Assert(rehearsed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", rehearsed.Stdout, rehearsed.Stderr))
	c.Assert(sqlServerServerNamedConstraints(c, target), qt.DeepEquals, held)
}
