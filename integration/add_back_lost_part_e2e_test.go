//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlserverexec"
)

// addBackDirectory writes init as version 1 of a new directory, applies it to
// database with the URL suffix query appended, writes change as version 2,
// and answers the directory.
func addBackDirectory(c *qt.C, database, query, init, change string) string {
	c.Helper()
	dir := c.TempDir()
	writeVersion := func(name, up string) {
		c.Assert(os.WriteFile(filepath.Join(dir, name+".up.sql"), []byte(up), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, name+".down.sql"), []byte("-- nothing\n"), 0o600), qt.IsNil)
	}
	writeVersion("0000000001_init", init)
	first := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database+query, "--migrations-dir", dir)
	c.Assert(first.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", first.Stdout, first.Stderr))
	writeVersion("0000000002_change", change)
	return dir
}

// lintDirectory writes init and change as versions 1 and 2 of a new
// migration directory, each with a down file that does nothing, and returns
// the directory.
func lintDirectory(c *qt.C, init, change string) string {
	c.Helper()
	dir := c.TempDir()
	for _, version := range []struct{ name, up string }{{"0000000001_init", init}, {"0000000002_change", change}} {
		c.Assert(os.WriteFile(filepath.Join(dir, version.name+".up.sql"), []byte(version.up), 0o600), qt.IsNil)
		c.Assert(os.WriteFile(filepath.Join(dir, version.name+".down.sql"), []byte("-- nothing\n"), 0o600), qt.IsNil)
	}
	return dir
}

// sqlServerConstraintCensus lists every CHECK, key and foreign key of the
// database at url as its schema, table, name, type, CHECK definition and
// is_not_trusted, in that order.
func sqlServerConstraintCensus(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT CONCAT(
			SCHEMA_NAME(o.schema_id) COLLATE DATABASE_DEFAULT, '.',
			OBJECT_NAME(o.parent_object_id) COLLATE DATABASE_DEFAULT, '.',
			o.name COLLATE DATABASE_DEFAULT, ' ', o.type COLLATE DATABASE_DEFAULT, ' ',
			COALESCE(cc.definition COLLATE DATABASE_DEFAULT, N''), ' ',
			COALESCE(cc.is_not_trusted, fk.is_not_trusted))
		FROM sys.objects AS o
		LEFT JOIN sys.check_constraints AS cc ON cc.object_id = o.object_id
		LEFT JOIN sys.foreign_keys AS fk ON fk.object_id = o.object_id
		WHERE o.type IN ('C', 'PK', 'UQ', 'F') AND o.is_ms_shipped = 0
		ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var census []string
	for rows.Next() {
		var line string
		c.Assert(rows.Scan(&line), qt.IsNil)
		census = append(census, line)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return census
}

// TestMigrationsRefuseASQLServerAddBackThatLosesAConstraint_FailurePath
// applies files that drop a constraint and add back something that does not
// restore it: a second CHECK named by a word other dialects open a clause
// with, dropped in one list with the first and never added back; a unique
// constraint added back WITH (IGNORE_DUP_KEY = ON), which drops duplicates
// rather than refusing them; a CHECK on [my col] added back on [mycol]; a
// CHECK added back to a new table under the name after ALTER SCHEMA TRANSFER
// moved the first one away; and a
// trusted CHECK the server named, added back unchecked, beside an unchecked
// CHECK of the same definition that a user named first. migrations up refuses
// each without --allow-destructive and leaves every constraint as it was, and
// migrations lint with a dev database reports each.
func TestMigrationsRefuseASQLServerAddBackThatLosesAConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{
			name: "a CHECK named owner dropped in a list",
			init: "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_a CHECK (n < 100), CONSTRAINT owner CHECK (n > 0));\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck_a, owner;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck_a CHECK (([n]<(100)));\n",
		},
		{
			name: "a unique constraint added back WITH IGNORE_DUP_KEY",
			init: "CREATE TABLE dbo.u (id int PRIMARY KEY, k int NULL, CONSTRAINT uq_k UNIQUE (k));\n",
			change: "ALTER TABLE [dbo].[u] DROP CONSTRAINT [uq_k];\n" +
				"ALTER TABLE [dbo].[u] ADD CONSTRAINT [uq_k] UNIQUE ([k]) WITH (IGNORE_DUP_KEY = ON);\n",
		},
		{
			name: "a CHECK on a column whose name holds a space",
			init: "CREATE TABLE dbo.t (id int PRIMARY KEY, [my col] int NULL, mycol int NULL, CONSTRAINT ck_m CHECK ([my col] > 0));\n",
			change: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_m];\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_m] CHECK (([mycol]>(0)));\n",
		},
		{
			name: "a CHECK added back after the table moves to another schema",
			init: "CREATE SCHEMA s2;\nCREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 0));\n",
			change: "ALTER TABLE [dbo].[t] DROP CONSTRAINT [ck_n];\n" +
				"ALTER SCHEMA [s2] TRANSFER [dbo].[t];\n" +
				"CREATE TABLE [dbo].[t] ([id] int NOT NULL, [n] int NULL);\n" +
				"ALTER TABLE [dbo].[t] ADD CONSTRAINT [ck_n] CHECK (([n]>(0)));\n",
		},
		{
			name: "a trusted CHECK the server named beside an unchecked one",
			init: "CREATE TABLE dbo.g (id int PRIMARY KEY, n int NULL CHECK (n > 0));\n" +
				"ALTER TABLE dbo.g WITH NOCHECK ADD CONSTRAINT a_ck CHECK (n > 0);\n",
			change: sqlserverexec.GeneratedDrop{Table: []string{"dbo", "g"}, Definition: "([n]>(0))"}.Statement() + "\n" +
				"ALTER TABLE [dbo].[g] WITH NOCHECK ADD CHECK (([n]>(0)));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			dir := addBackDirectory(c, database, "", test.init, test.change)
			before := sqlServerConstraintCensus(c, database)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(sqlServerConstraintCensus(c, database), qt.DeepEquals, before)
			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
		})
	}
}

// TestMigrationsRefuseASQLServerAddBackOnTheTableANameResolvesTo_FailurePath
// connects with `schema=s1` on the URL to a database whose dbo.t and s1.t
// each hold a CHECK named ck, of different conditions, and applies a file
// that drops ck from t, written without a schema, and adds back s1's
// condition. The parameter does not move where SQL Server resolves such a
// name: the server drops and adds dbo's ck, which loses n > 10. migrations up
// refuses the file and leaves both CHECKs as they were.
func TestMigrationsRefuseASQLServerAddBackOnTheTableANameResolvesTo_FailurePath(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE SCHEMA s1")
	dir := addBackDirectory(c, database, "&schema=s1",
		"CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck CHECK (n > 10));\n"+
			"CREATE TABLE s1.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck CHECK (n > 0));\n",
		"ALTER TABLE t DROP CONSTRAINT ck;\nALTER TABLE t ADD CONSTRAINT ck CHECK (([n]>(0)));\n")
	before := sqlServerConstraintCensus(c, database)

	up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database+"&schema=s1", "--migrations-dir", dir)

	c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
	c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
	c.Assert(sqlServerConstraintCensus(c, database), qt.DeepEquals, before)
}

// postgresConstraintCensus lists every constraint of the public schema of the
// database at url as its table, its name and its definition.
func postgresConstraintCensus(c *qt.C, url string) []string {
	c.Helper()
	rows, err := connectDevDialect(c, url).QueryContext(c.Context(), `
		SELECT conrelid::regclass::text || '.' || conname || ' ' || pg_get_constraintdef(oid)
		FROM pg_constraint
		WHERE connamespace = 'public'::regnamespace AND contype IN ('c', 'f', 'p', 'u')
		ORDER BY 1`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Check(rows.Close(), qt.IsNil) }()
	var census []string
	for rows.Next() {
		var line string
		c.Assert(rows.Scan(&line), qt.IsNil)
		census = append(census, line)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return census
}

// TestMigrationsRefuseAPostgresAddBackThatLosesAConstraint_FailurePath applies
// files that drop a constraint and add back a weaker one, or add it to
// another table: a MATCH FULL foreign key added back MATCH SIMPLE, which
// accepts a row whose key is half NULL; a NULLS NOT DISTINCT unique constraint
// added back without it, which accepts two NULL keys; and a CHECK added back
// after the table was renamed and created again under its name, which leaves
// the renamed table without it. migrations up refuses each without
// --allow-destructive and leaves every constraint as it was, and migrations
// lint with a dev database reports each.
func TestMigrationsRefuseAPostgresAddBackThatLosesAConstraint_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{
			name: "a MATCH FULL foreign key",
			init: "CREATE TABLE p (a int, b int, PRIMARY KEY (a, b));\n" +
				"CREATE TABLE c (id int PRIMARY KEY, a int, b int, CONSTRAINT c_ab_fkey FOREIGN KEY (a, b) REFERENCES p (a, b) MATCH FULL);\n",
			change: "ALTER TABLE c DROP CONSTRAINT c_ab_fkey;\n" +
				"ALTER TABLE c ADD CONSTRAINT c_ab_fkey FOREIGN KEY (a, b) REFERENCES p (a, b);\n",
		},
		{
			name: "a NULLS NOT DISTINCT unique constraint",
			init: "CREATE TABLE u (id int PRIMARY KEY, k int, CONSTRAINT u_k_key UNIQUE NULLS NOT DISTINCT (k));\n",
			change: "ALTER TABLE u DROP CONSTRAINT u_k_key;\n" +
				"ALTER TABLE u ADD CONSTRAINT u_k_key UNIQUE (k);\n",
		},
		{
			name: "a CHECK added back after the table is renamed",
			init: "CREATE TABLE t (id int PRIMARY KEY, n int, CONSTRAINT t_n CHECK (n > 0));\n",
			change: "ALTER TABLE t DROP CONSTRAINT t_n;\n" +
				"ALTER TABLE t RENAME TO t_old;\n" +
				"CREATE TABLE t (id int PRIMARY KEY, n int);\n" +
				"ALTER TABLE t ADD CONSTRAINT t_n CHECK (n > 0);\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := postgresScratchDevURL(c, "ptah_add_back_part")
			dir := addBackDirectory(c, database, "", test.init, test.change)
			before := postgresConstraintCensus(c, database)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)
			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir,
				"--dev-url", postgresScratchDevURL(c, "ptah_add_back_part_dev"))

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-")
			c.Assert(postgresConstraintCensus(c, database), qt.DeepEquals, before)
			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-")
		})
	}
}

// TestMigrationsRefuseAPostgresAddBackAfterAStatementOffTheList_FailurePath
// applies files that drop a constraint of public.t or public.p and add it
// back after a statement that is not on the list an add-back may follow, or
// with ONLY. Each statement makes the add-back land elsewhere: SET LOCAL
// search_path and a schema created or renamed to the connecting role's name
// move the bare name t to another schema's table, and ALTER TABLE ONLY on a
// partitioned table adds the unique constraint on an invalid index that
// refuses no duplicate and leaves the partition without one. An UPDATE or an
// INSERT ... SELECT whose set_config('search_path', ...) runs on a row of t
// moves the bare name t too, a detached partition keeps no constraint the
// partitioned table adds back, and a child that leaves its parent keeps no
// CHECK the parent adds back. So does a set_config that a BEFORE INSERT
// trigger runs for an INSERT whose text calls nothing, one a DELETE calls as
// a FROM item, and one the drop statement's own ALTER COLUMN ... USING calls
// on a row of t. migrations up refuses each without
// --allow-destructive and leaves every constraint of public as it was.
func TestMigrationsRefuseAPostgresAddBackAfterAStatementOffTheList_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{
			name: "SET LOCAL search_path",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nSET LOCAL search_path TO s1;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name:   "a schema of the role's name created with a table",
			init:   postgresCheckedTable,
			change: postgresAddBackInANewSchema,
		},
		{
			name: "a schema renamed to the role's name",
			init: postgresCheckedTable + "CREATE SCHEMA s9;\nCREATE TABLE s9.t (id int PRIMARY KEY, n int);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nALTER SCHEMA s9 RENAME TO postgres;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name:   "a unique constraint added back with ONLY on a partitioned table",
			init:   postgresPartitionedTable,
			change: postgresAddBackWithOnly,
		},
		{
			name: "an UPDATE that sets the search path",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\nINSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nUPDATE t SET n = n WHERE set_config('search_path', 's1', true) IS NOT NULL;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "an INSERT SELECT that sets the search path",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\nINSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\n" +
				"INSERT INTO t (id, n) SELECT id + 100, n FROM t WHERE set_config('search_path', 's1', true) IS NOT NULL;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name:   "a partition detached",
			init:   postgresPartitionedTable,
			change: "ALTER TABLE p DROP CONSTRAINT p_k;\nALTER TABLE p DETACH PARTITION p1;\nALTER TABLE p ADD CONSTRAINT p_k UNIQUE (id, k);\n",
		},
		{
			name: "a child that leaves its parent",
			init: "CREATE TABLE pa (id int, n int, CONSTRAINT pa_ck CHECK (n > 0));\nCREATE TABLE ch () INHERITS (pa);\n",
			change: "ALTER TABLE pa DROP CONSTRAINT pa_ck;\nALTER TABLE ch NO INHERIT pa;\n" +
				"ALTER TABLE pa ADD CONSTRAINT pa_ck CHECK (n > 0);\n",
		},
		{
			name: "an INSERT a trigger sets the search path for",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\n" +
				"CREATE FUNCTION setsp() RETURNS trigger LANGUAGE plpgsql AS $$BEGIN PERFORM set_config('search_path', 's1', true); RETURN NEW; END$$;\n" +
				"CREATE TRIGGER t_setsp BEFORE INSERT ON t FOR EACH ROW EXECUTE FUNCTION setsp();\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nINSERT INTO t VALUES (2, 2);\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "a DELETE that sets the search path in a FROM item",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck;\nDELETE FROM t USING set_config('search_path', 's1', true) AS s WHERE t.id < 0;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
		{
			name: "a drop that sets the search path in its own clauses",
			init: postgresCheckedTable + "CREATE SCHEMA s1;\nCREATE TABLE s1.t (id int PRIMARY KEY, n int);\nINSERT INTO t VALUES (1, 1);\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck, ALTER COLUMN n TYPE bigint USING (n + length(set_config('search_path', 's1', true)) * 0);\n" +
				"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := postgresScratchDevURL(c, "ptah_add_back_list")
			dir := addBackDirectory(c, database, "", test.init, test.change)
			before := postgresConstraintCensus(c, database)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(postgresConstraintCensus(c, database), qt.DeepEquals, before)
		})
	}
}

// The tables and changes the PostgreSQL tests above and below share.
const (
	postgresCheckedTable        = "CREATE TABLE t (id int PRIMARY KEY, n int, CONSTRAINT ck CHECK (n > 0));\n"
	postgresAddBackInANewSchema = "ALTER TABLE t DROP CONSTRAINT ck;\nCREATE SCHEMA postgres CREATE TABLE t (id int, n int);\n" +
		"ALTER TABLE t ADD CONSTRAINT ck CHECK (n > 0);\n"
	postgresPartitionedTable = "CREATE TABLE p (id int, k int, CONSTRAINT p_k UNIQUE (id, k)) PARTITION BY RANGE (id);\n" +
		"CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (100);\n"
	postgresAddBackWithOnly = "ALTER TABLE p DROP CONSTRAINT p_k;\nALTER TABLE ONLY p ADD CONSTRAINT p_k UNIQUE (id, k);\n"
)

// TestMigrationsLintReportsAPostgresAddBackAfterAStatementOffTheList_FailurePath
// lints, with a dev database, the files above whose statements the dev
// replay accepts: a schema of the role's name created with a table between
// the drop and the add-back, and an add-back with ONLY on a partitioned
// table. The replay refuses SET search_path and ALTER SCHEMA, so the other
// files fail there. migrations lint reports the drop of each.
func TestMigrationsLintReportsAPostgresAddBackAfterAStatementOffTheList_FailurePath(t *testing.T) {
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{name: "a schema of the role's name created with a table", init: postgresCheckedTable, change: postgresAddBackInANewSchema},
		{name: "a unique constraint added back with ONLY on a partitioned table", init: postgresPartitionedTable, change: postgresAddBackWithOnly},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			dir := lintDirectory(c, test.init, test.change)

			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir,
				"--dev-url", postgresScratchDevURL(c, "ptah_add_back_list_dev"))

			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
		})
	}
}

// TestMigrationsRefuseASQLServerAddBackAfterAStatementOffTheList_FailurePath
// applies files that drop a CHECK of dbo.t and add it back after a statement
// that is not on the list an add-back may follow: EXECUTE AS a user whose
// default schema is app, which resolves the bare name t to app.t, and SET
// NOEXEC ON, after which the add-back compiles and never runs. migrations up
// refuses each without --allow-destructive and leaves every constraint as it
// was.
func TestMigrationsRefuseASQLServerAddBackAfterAStatementOffTheList_FailurePath(t *testing.T) {
	const table = "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 0));\n"
	tests := []struct {
		name   string
		init   string
		change string
	}{
		{
			name: "EXECUTE AS a user of another default schema",
			init: table + "CREATE SCHEMA app;\nCREATE TABLE app.t (id int PRIMARY KEY, n int NULL);\n" +
				"CREATE USER rp2u WITHOUT LOGIN WITH DEFAULT_SCHEMA = app;\nGRANT ALTER ON SCHEMA::app TO rp2u;\n",
			change: "ALTER TABLE t DROP CONSTRAINT ck_n;\nEXECUTE AS USER = 'rp2u';\n" +
				"ALTER TABLE t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\nREVERT;\n",
		},
		{
			name: "SET NOEXEC ON",
			init: table,
			change: "ALTER TABLE t DROP CONSTRAINT ck_n;\nSET NOEXEC ON;\n" +
				"ALTER TABLE t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\n",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c)
			dir := addBackDirectory(c, database, "", test.init, test.change)
			before := sqlServerConstraintCensus(c, database)

			up := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "up", "--db-url", database, "--migrations-dir", dir)

			c.Assert(up.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", up.Stdout))
			c.Assert(up.Stdout+up.Stderr, qt.Contains, "integrity/drop-untyped-constraint")
			c.Assert(sqlServerConstraintCensus(c, database), qt.DeepEquals, before)
		})
	}
}

// TestMigrationsLintRefusesToReplayASQLServerSetThatStopsTheSession_FailurePath lints,
// with a dev database, a file that drops a CHECK and adds it back after a SET
// that stops the session running statements: NOEXEC, or one of the SHOWPLAN
// options, which leave the add-back unrun. The dev replay refuses the SET,
// which would leave its own cleanup unrun too, and migrations lint fails on
// the refusal.
func TestMigrationsLintRefusesToReplayASQLServerSetThatStopsTheSession_FailurePath(t *testing.T) {
	for _, option := range []string{"NOEXEC", "SHOWPLAN_XML", "SHOWPLAN_ALL", "SHOWPLAN_TEXT"} {
		t.Run(option, func(t *testing.T) {
			c := qt.New(t)
			dir := lintDirectory(c, "CREATE TABLE dbo.t (id int PRIMARY KEY, n int NULL, CONSTRAINT ck_n CHECK (n > 0));\n",
				"ALTER TABLE t DROP CONSTRAINT ck_n;\nSET "+option+" ON;\nALTER TABLE t ADD CONSTRAINT ck_n CHECK (([n]>(0)));\n")

			lint := clirun.Run(c, clirun.Ptah, clirun.Options{}, "migrations", "lint", "--migrations-dir", dir, "--dev-url", sqlServerTableOf(c))

			c.Assert(lint.ExitCode, qt.Not(qt.Equals), 0, qt.Commentf("stdout:\n%s", lint.Stdout))
			c.Assert(lint.Stdout+lint.Stderr, qt.Contains, "sqlserver migration replay rejects SET "+option+" ON")
		})
	}
}
