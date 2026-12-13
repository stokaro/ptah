//go:build integration

package integration_test

import (
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// sqlServerCheckRows answers is_system_named, is_disabled, is_not_trusted
// and the definition of every CHECK in the database at url, as `named
// disabled untrusted definition` rows in definition order, leaving out the
// name the server may have chosen.
func sqlServerCheckRows(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(is_system_named, ' ', is_disabled, ' ', is_not_trusted, ' ', definition)
		FROM sys.check_constraints ORDER BY definition`)
	c.Assert(err, qt.IsNil)
	defer rows.Close()
	var states []string
	for rows.Next() {
		var state string
		c.Assert(rows.Scan(&state), qt.IsNil)
		states = append(states, state)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return states
}

// sqlServerColumnType answers the type of dbo.t.n in the database at url.
func sqlServerColumnType(c *qt.C, url string) string {
	c.Helper()
	var name string
	c.Assert(connectDevDialect(c, url).QueryRowContext(c.Context(),
		"SELECT CASE WHEN TYPE_NAME(user_type_id) IN (N'decimal', N'numeric') "+
			"THEN CONCAT(TYPE_NAME(user_type_id), N'(', precision, N',', scale, N')') ELSE TYPE_NAME(user_type_id) END "+
			"FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'n'").Scan(&name), qt.IsNil)
	return name
}

// sqlServerTableOf creates a new database, runs setup in it, and answers its
// URL.
func sqlServerTableOf(c *qt.C, setup ...string) string {
	c.Helper()
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s",
		replaceSQLServerDatabase)
	conn := connectDevDialect(c, database)
	for _, statement := range setup {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	return database
}

// TestSchemaApplyChangesASQLServerColumnUnderACheck_HappyPath applies a
// schema file that widens n from int to bigint under a CHECK that reads it,
// held enabled, held disabled over a row it refuses, or named by the server.
// The plan drops the CHECK before the ALTER COLUMN and adds it back after, in
// the state the database holds it in, and a second plan finds nothing to do.
// One the server named comes back under the name Ptah gives an unnamed CHECK
// on n, t_n_check, which the second plan pairs with the declaration.
// Without the drop the server answers the ALTER COLUMN with error 5074, and a
// disabled CHECK added back checked fails with error 547 on the row
// (stokaro/ptah#7371).
func TestSchemaApplyChangesASQLServerColumnUnderACheck_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		setup    []string
		document string
		checks   []string
	}{
		{
			name:     "enabled",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 1))"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL, CONSTRAINT ck_n CHECK (n > 1));\n",
			checks:   []string{"0 0 0 ([n]>(1))"},
		},
		{
			name: "disabled over a row it refuses",
			setup: []string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 1))",
				"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n",
				"INSERT INTO dbo.t (id, n) VALUES (1, 0)",
			},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL, CONSTRAINT ck_n CHECK (n > 1));\n" +
				"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n;\n",
			checks: []string{"0 1 1 ([n]>(1))"},
		},
		{
			name:     "named by the server",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL CHECK (n > 1))"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL CHECK (n > 1));\n",
			checks:   []string{"0 0 0 ([n]>(1))"},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			document := sqlServerSchemaFile(c, test.document)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, test.checks)
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
		})
	}
}

// TestMigrationsDownRestoresASQLServerColumnUnderACheck_HappyPath holds ck_n
// disabled over a row it refuses, generates the migration that widens n from
// int to bigint, applies it, and rolls it back. The rollback drops ck_n before
// it narrows n back to int and adds it back disabled after, so the server
// reads back int and ck_n disabled, as the change found them
// (stokaro/ptah#7371).
func TestMigrationsDownRestoresASQLServerColumnUnderACheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 1))",
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n",
		"INSERT INTO dbo.t (id, n) VALUES (1, 0)",
	)
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL, CONSTRAINT ck_n CHECK (n > 1));\n"+
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT ck_n;\n")
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	// The drop of ck_n ahead of the column change is a DROP CONSTRAINT, which
	// the apply gate refuses without --allow-destructive: it reads no starting
	// state, so it cannot say the add-back restores ck_n.
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
		"--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")

	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
	c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"0 1 1 ([n]>(1))"})
}

// TestMigrationsDownRestoresASQLServerColumnUnderAServerNamedCheck_HappyPath
// holds an unnamed CHECK on n, which the server names CK__t__n__<hash>, and
// generates the migration that widens n to bigint. The up drops the CHECK and
// adds it back as t_n_check, the name Ptah gives an unnamed CHECK on n, so the
// next plan finds nothing to do and the down drops a name the up wrote: added
// back unnamed, the server names it again and the down's drop of the name the
// read found fails with error 3728. The down adds it back unnamed, so the
// server names it, as the change found it.
func TestMigrationsDownRestoresASQLServerColumnUnderAServerNamedCheck_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL CHECK (n > 0))")
	document := sqlServerSchemaFile(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL CHECK (n > 0));\n")
	dir := c.TempDir()
	generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
		"--schema-file", document, "--migrations-dir", dir)
	c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
		"--allow-destructive")
	c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"t_n_check 0 0"})
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")

	down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
		"--migrations-dir", dir, "--target", "0", "--confirm")

	c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
	c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
	c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"1 0 0 ([n]>(0))"})
}

// TestMigrationsDownRestoresASQLServerColumnUnderADisabledServerNamedCheck_HappyPath
// holds an unnamed CHECK on n disabled, which the server names
// CK__t__n__<hash>, and generates the migration that widens n to bigint.
//
// The up drops the CHECK and adds it back disabled as t_n_check, so the next
// plan finds nothing to do. A declaration that disables it names it
// t_n_check, and the up adds it under that name in place of a rename, whose
// old name the column change has dropped; over a row the CHECK refuses, it
// stays disabled. One the declaration leaves unnamed and enabled comes back as
// t_n_check too, and the up enables it under that name. The down drops
// t_n_check and adds the CHECK back without a name, so the server names it
// again, and disables it through a lookup of the server-named CHECK of that
// definition the add leaves enabled and not trusted. Added back under the
// name read, it holds a name the server did not give it, marked as chosen by
// a user (stokaro/ptah#7461).
func TestMigrationsDownRestoresASQLServerColumnUnderADisabledServerNamedCheck_HappyPath(t *testing.T) {
	tests := []struct {
		name     string
		rows     []string
		document string
		up       string
	}{
		{
			name: "declared disabled as t_n_check over a row it refuses",
			rows: []string{"INSERT INTO dbo.t (id, n) VALUES (1, 0)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL, CONSTRAINT t_n_check CHECK (n > 0));\n" +
				"ALTER TABLE dbo.t NOCHECK CONSTRAINT t_n_check;\n",
			up: "t_n_check 1 1",
		},
		{
			name:     "declared unnamed and enabled",
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL CHECK (n > 0));\n",
			up:       "t_n_check 0 0",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, append([]string{
				"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL CHECK (n > 0))",
				"DECLARE @c sysname = (SELECT name FROM sys.check_constraints); EXEC('ALTER TABLE dbo.t NOCHECK CONSTRAINT ' + @c)",
			}, test.rows...)...)
			document := sqlServerSchemaFile(c, test.document)
			dir := c.TempDir()
			generated := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "generate", "--db-url", database,
				"--schema-file", document, "--migrations-dir", dir)
			c.Assert(generated.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", generated.Stdout, generated.Stderr))
			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir,
				"--allow-destructive")
			c.Assert(up.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", up.Stdout, up.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "bigint")
			c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{test.up})
			again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
			c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
			c.Assert(again.Stdout, qt.Contains, "Schemas are synced")

			down := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "down", "--db-url", database,
				"--migrations-dir", dir, "--target", "0", "--confirm")

			c.Assert(down.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", down.Stdout, down.Stderr))
			c.Assert(sqlServerColumnType(c, database), qt.Equals, "int")
			c.Assert(sqlServerCheckRows(c, database), qt.DeepEquals, []string{"1 1 1 ([n]>(0))"})
		})
	}
}

// TestSchemaApplyRefusesASQLServerColumnChangeUnderAnIndex_FailurePath
// applies a schema file that changes the type or the nullability of n under
// an index or a primary key. SQL Server answers the ALTER COLUMN with error
// 5074 while either stands, a longer decimal under the key and NULL to NOT
// NULL under the index included, so the plan is refused before any statement
// runs and n keeps its type (stokaro/ptah#7371).
func TestSchemaApplyRefusesASQLServerColumnChangeUnderAnIndex_FailurePath(t *testing.T) {
	tests := []struct {
		name     string
		setup    []string
		document string
		want     string
		held     string
	}{
		{
			name:     "int to bigint under an index",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL)", "CREATE INDEX ix_n ON dbo.t (n)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n bigint NULL);\nCREATE INDEX ix_n ON dbo.t (n);\n",
			want:     `cannot change while index "ix_n" depends on it`,
			held:     "int",
		},
		{
			name:     "a longer decimal under a primary key",
			setup:    []string{"CREATE TABLE dbo.t (n decimal(10,2) NOT NULL CONSTRAINT t_pkey PRIMARY KEY)"},
			document: "CREATE TABLE dbo.t (n decimal(12,2) NOT NULL CONSTRAINT t_pkey PRIMARY KEY);\n",
			want:     `cannot change while primary key constraint "t_pkey" depends on it`,
			held:     "decimal(10,2)",
		},
		{
			name:     "a longer NOT NULL under an index",
			setup:    []string{"CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(10) NULL)", "CREATE INDEX ix_n ON dbo.t (n)"},
			document: "CREATE TABLE dbo.t (id int PRIMARY KEY, n nvarchar(20) NOT NULL);\nCREATE INDEX ix_n ON dbo.t (n);\n",
			want:     `the type, collation or nullability of column "n" of table "dbo.t" cannot change while index "ix_n" depends on it`,
			held:     "nvarchar",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, test.setup...)
			document := sqlServerSchemaFile(c, test.document)

			run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

			c.Assert(run.ExitCode, qt.Not(qt.Equals), 0)
			c.Assert(run.Stderr, qt.Contains, test.want)
			c.Assert(sqlServerColumnType(c, database), qt.Equals, test.held)
		})
	}
}

// TestSchemaApplyKeepsASQLServerForeignKeyDisabledAcrossAColumnChange_HappyPath
// widens both ends of fk_p, which the database holds disabled over a row it
// refuses. SQL Server takes a longer nvarchar under the primary key p_pkey,
// and the plan drops fk_p ahead of the column changes and adds it back after
// them. The ADD checks no row and fk_p is disabled again, so it reads back
// disabled and untrusted and the next diff plans nothing; a plain ADD fails
// with error 547 on that row.
func TestSchemaApplyKeepsASQLServerForeignKeyDisabledAcrossAColumnChange_HappyPath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c,
		"CREATE TABLE dbo.p (id nvarchar(10) NOT NULL CONSTRAINT p_pkey PRIMARY KEY)",
		"CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pkey PRIMARY KEY, p_id nvarchar(10) NULL, "+
			"CONSTRAINT fk_p FOREIGN KEY (p_id) REFERENCES dbo.p (id))",
		"ALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p",
		"INSERT INTO dbo.p VALUES (N'a')",
		"INSERT INTO dbo.t VALUES (1, N'zz')",
	)
	document := sqlServerSchemaFile(c,
		"CREATE TABLE dbo.p (id nvarchar(20) NOT NULL CONSTRAINT p_pkey PRIMARY KEY);\n"+
			"CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pkey PRIMARY KEY, p_id nvarchar(20) NULL, "+
			"CONSTRAINT fk_p FOREIGN KEY (p_id) REFERENCES dbo.p (id));\n"+
			"ALTER TABLE dbo.t NOCHECK CONSTRAINT fk_p;\n",
	)

	run := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "apply", "--db-url", database, "--to", document, "--auto-approve")

	c.Assert(run.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", run.Stdout, run.Stderr))
	c.Assert(sqlServerConstraintStates(c, database), qt.DeepEquals, []string{"fk_p 1 1"})
	again := clirun.Run(c, clirun.Ptah, clirun.Options{}, "schema", "diff", "--from", database, "--to", document)
	c.Assert(again.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", again.Stdout, again.Stderr))
	c.Assert(again.Stdout, qt.Contains, "Schemas are synced")
}
