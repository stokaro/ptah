//go:build integration

package integration_test

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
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
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "the migration expects 1 CHECK constraint on table [dbo].[t] named by the server or named CK__t__n__")
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "and finds 0; it drops none. The definition it looks for is ([n]>(0))")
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

// sqlServerGeneratedDrop generates, against the database at source, the
// migration from what it holds to schema, and answers its directory.
func sqlServerGeneratedDrop(c *qt.C, source, schema string) string {
	c.Helper()
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", source,
		"--schema-file", sqlServerSchemaFile(c, schema), "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	return dir
}

// sqlServerDisabledTwinSetup creates t with t_pk and two server-named CHECKs
// (n > 0), the second added WITH NOCHECK and then disabled.
var sqlServerDisabledTwinSetup = []string{
	"CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int, m int NOT NULL)",
	"ALTER TABLE dbo.t ADD CHECK (n > 0)",
	"ALTER TABLE dbo.t WITH NOCHECK ADD CHECK (n > 0)",
	"DECLARE @n sysname = (SELECT name FROM sys.check_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.t') AND is_not_trusted = 1);" +
		" DECLARE @disable nvarchar(max) = N'ALTER TABLE dbo.t NOCHECK CONSTRAINT ' + QUOTENAME(@n); EXEC (@disable)",
}

// TestMigrationsUpAgainAfterDownDropsSQLServerServerNamedConstraints_HappyPath
// applies a migration that drops a constraint the server named, rolls it back,
// and applies it again. The rollback adds the primary key back under the name
// the server gave it, so the server records the name as the author's,
// is_system_named 0, and adds a disabled CHECK beside an enabled twin back
// without a name, so the server names it again (stokaro/ptah#7461). The lookup
// also finds a constraint under the name it recorded, so the second apply
// drops the key. Found only among names the server chose, it fails with error
// 50000 (stokaro/ptah#7378).
func TestMigrationsUpAgainAfterDownDropsSQLServerServerNamedConstraints_HappyPath(t *testing.T) {
	tests := []struct {
		name   string
		setup  []string
		schema string
		want   []string
	}{
		{
			name:   "a primary key",
			setup:  []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int CHECK (n > 0), m int NOT NULL)"},
			schema: "CREATE TABLE dbo.t (id int NOT NULL, n int NULL, m int NOT NULL, CONSTRAINT t_pk PRIMARY KEY (m));\n",
			want:   nil,
		},
		{
			name:   "a disabled twin CHECK",
			setup:  sqlServerDisabledTwinSetup,
			schema: "CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, n int NULL, m int NOT NULL, CHECK (n > 0));\n",
			want:   []string{"1 0 0 ([n]>(0))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			target := sqlServerTableOf(c, test.setup...)
			dir := sqlServerGeneratedDrop(c, target, test.schema)
			run := func(args ...string) clirun.Result {
				return clirun.Run(c, clirun.Ptah, clirun.Options{}, append(args, "--db-url", target, "--migrations-dir", dir)...)
			}

			first := run("migrations", "up", "--allow-destructive")
			down := run("migrations", "down", "--limit", "1", "--confirm")
			again := run("migrations", "up", "--allow-destructive")

			c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(sqlServerCheckRows(c, target), qt.DeepEquals, test.want)
			c.Assert(sqlServerServerNamedConstraints(c, target), qt.Contains, "t_pk")
		})
	}
}

// TestMigrationsUpDropsOneOfSQLServerIdenticalTwinChecks_HappyPath applies
// the migration that keeps one of two server-named CHECKs (n > 0) in the same
// state. The two cannot be told apart, so the drop takes either, and the table
// keeps one. A lookup that refuses to choose between them fails with error
// 50000, where a drop by name succeeds (stokaro/ptah#7378).
func TestMigrationsUpDropsOneOfSQLServerIdenticalTwinChecks_HappyPath(t *testing.T) {
	c := qt.New(t)
	target := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int)",
		"ALTER TABLE dbo.t ADD CHECK (n > 0)", "ALTER TABLE dbo.t ADD CHECK (n > 0)")
	dir := sqlServerGeneratedDrop(c, target, "CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, n int NULL, CHECK (n > 0));\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerCheckRows(c, target), qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
}

// TestMigrationsUpDropsOneOfSQLServerIdenticalTwinChecks_FailurePath applies
// the migration that keeps one of two identical twins to a database whose t
// holds one such CHECK. Dropping it would take the CHECK the migration keeps,
// so the file fails, names how many it expects and finds, and the table keeps
// its CHECK.
func TestMigrationsUpDropsOneOfSQLServerIdenticalTwinChecks_FailurePath(t *testing.T) {
	c := qt.New(t)
	source := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int)",
		"ALTER TABLE dbo.t ADD CHECK (n > 0)", "ALTER TABLE dbo.t ADD CHECK (n > 0)")
	target := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, n int)", "ALTER TABLE dbo.t ADD CHECK (n > 0)")
	dir := sqlServerGeneratedDrop(c, source, "CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, n int NULL, CHECK (n > 0));\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "the migration expects 2 CHECK constraints on table [dbo].[t]")
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "and finds 1; it drops none")
	c.Assert(sqlServerCheckRows(c, target), qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
}

// TestMigrationsUpDropsALongSQLServerServerNamedCheck_HappyPath applies the
// migration that drops a server-named CHECK over 400 listed values, which the
// server stores as a definition of 5998 characters. The definition is held in
// a variable and read into the message from there, so the batch compiles.
// Written into the THROW message as a literal, it is longer than the 4000
// characters a literal there may be, and the server refuses the batch with
// error 103 though the CHECK is found (stokaro/ptah#7378).
func TestMigrationsUpDropsALongSQLServerServerNamedCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	values := make([]string, 0, 400)
	for index := range 400 {
		values = append(values, fmt.Sprintf("'v%04d'", index))
	}
	target := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int CONSTRAINT t_pk PRIMARY KEY, s varchar(10) CHECK (s IN ("+strings.Join(values, ", ")+")))")
	dir := sqlServerGeneratedDrop(c, target, "CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pk PRIMARY KEY, s varchar(10) NULL);\n")

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", target, "--migrations-dir", dir, "--allow-destructive")

	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerCheckRows(c, target), qt.HasLen, 0)
}
