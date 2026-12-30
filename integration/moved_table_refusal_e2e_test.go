//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// movedTableSchema is a file that declares t in app after
// `SET search_path TO app`, as a database built by a reader that did not
// follow the path holds it in public.
const movedTableSchema = "CREATE SCHEMA app;\nSET search_path TO app;\nCREATE TABLE t (id int PRIMARY KEY);\n"

// heldPublicTable is a PostgreSQL scratch database holding public.t with one
// row, and the path of a file holding movedTableSchema.
func heldPublicTable(c *qt.C, prefix string) (target, file string) {
	c.Helper()
	target = postgresScratchURLOn(c, dbtarget.PostgreSQL, prefix)
	_, err := connectDevDialect(c, target).ExecContext(c.Context(),
		"CREATE TABLE public.t (id int PRIMARY KEY); INSERT INTO public.t VALUES (7)")
	c.Assert(err, qt.IsNil)
	file = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(movedTableSchema), 0o600), qt.IsNil)
	return target, file
}

// TestSchemaApplyRefusesATableMovedToAnotherSchemaE2E applies a file that
// declares app.t to a database holding public.t with a row. The plan would
// drop public.t and create app.t, so the apply refuses before it runs a
// statement, and names the move. After the move the next apply plans
// nothing, and the row is where the file declares the table.
func TestSchemaApplyRefusesATableMovedToAnotherSchemaE2E(t *testing.T) {
	c := qt.New(t)
	target, file := heldPublicTable(c, "ptah_moved_table")
	args := []string{"schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve"}

	refused := runPtahIn(c, args...)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "the plan drops table public.t and creates table app.t, and the rows of public.t would be lost")
	c.Assert(refused.Stderr, qt.Contains, "create schema app and move the table before the plan runs: ALTER TABLE \"public\".\"t\" SET SCHEMA \"app\"")
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT count(*)::text FROM public.t",
		"SELECT (to_regnamespace('app') IS NULL)::text",
	}), qt.DeepEquals, [][]string{{"1"}, {"true"}})

	_, err := connectDevDialect(c, target).ExecContext(c.Context(), "CREATE SCHEMA app; ALTER TABLE \"public\".\"t\" SET SCHEMA \"app\"")
	c.Assert(err, qt.IsNil)
	moved := runPtahIn(c, args...)

	c.Assert(moved.ExitCode, qt.Equals, 0, historyComment(moved))
	c.Assert(moved.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{"SELECT id::text FROM app.t"}), qt.DeepEquals, [][]string{{"7"}})
}

// TestSchemaApplyRecreatesAMovedTableOnRequestE2E asks for the drop and the
// create with --recreate-moved-tables: app.t is created empty, and public.t
// is gone with its row.
func TestSchemaApplyRecreatesAMovedTableOnRequestE2E(t *testing.T) {
	c := qt.New(t)
	target, file := heldPublicTable(c, "ptah_moved_recreate")

	applied := runPtahIn(c, "schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve", "--recreate-moved-tables")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(catalogReadBack(c, target, []string{
		"SELECT count(*)::text FROM app.t",
		"SELECT (to_regclass('public.t') IS NULL)::text",
	}), qt.DeepEquals, [][]string{{"0"}, {"true"}})
}

// TestSchemaApplyRefusesASQLServerTableMovedToAnotherSchemaE2E applies a
// file that declares app.t to a database holding dbo.t with a row. After
// `ALTER SCHEMA [app] TRANSFER [dbo].[t]`, which the refusal names, the next apply
// plans nothing and the row is in app.t.
func TestSchemaApplyRefusesASQLServerTableMovedToAnotherSchemaE2E(t *testing.T) {
	c := qt.New(t)
	target := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	_, err := connectDevDialect(c, target).ExecContext(c.Context(),
		"CREATE TABLE dbo.t (id int NOT NULL CONSTRAINT t_pkey PRIMARY KEY); INSERT INTO dbo.t VALUES (7)")
	c.Assert(err, qt.IsNil)
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE SCHEMA app\nGO\nCREATE TABLE app.t (id int NOT NULL PRIMARY KEY)\nGO\n"), 0o600), qt.IsNil)
	args := []string{"schema", "apply", "--db-url", target, "--schema-file", file, "--auto-approve"}

	refused := runPtahIn(c, args...)

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "the plan drops table dbo.t and creates table app.t, and the rows of dbo.t would be lost")
	c.Assert(refused.Stderr, qt.Contains, "create schema app and move the table before the plan runs: ALTER SCHEMA [app] TRANSFER [dbo].[t]")

	conn := connectDevDialect(c, target)
	_, err = conn.ExecContext(c.Context(), "CREATE SCHEMA app")
	c.Assert(err, qt.IsNil)
	_, err = conn.ExecContext(c.Context(), "ALTER SCHEMA [app] TRANSFER [dbo].[t]")
	c.Assert(err, qt.IsNil)
	moved := runPtahIn(c, args...)

	c.Assert(moved.ExitCode, qt.Equals, 0, historyComment(moved))
	c.Assert(moved.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, target, []string{"SELECT CAST(id AS varchar(10)) FROM app.t"}), qt.DeepEquals, [][]string{{"7"}})
}

// compatMovedTableApply runs `ptah-compat schema apply` of movedTableSchema
// against a database holding public.t with a row, with env added to an
// environment holding no other PTAH_* variable, and returns the run and the
// database.
func compatMovedTableApply(c *qt.C, prefix string, env ...string) (clirun.Result, string) {
	c.Helper()
	target, file := heldPublicTable(c, prefix)
	dev := postgresScratchURLOn(c, dbtarget.PostgreSQL, prefix+"_dev")
	run := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir(), Env: append(clirun.WithoutPtahVariables(os.Environ()), env...)},
		"schema", "apply", "--url", target, "--to", "file://"+filepath.ToSlash(file), "--dev-url", dev, "--auto-approve")
	return run, target
}

// TestCompatSchemaApplyRefusesATableMovedToAnotherSchemaE2E is the refusal on
// the compatibility surface, which names the variable that asks for the drop
// and the create.
func TestCompatSchemaApplyRefusesATableMovedToAnotherSchemaE2E(t *testing.T) {
	c := qt.New(t)

	refused, target := compatMovedTableApply(c, "ptah_moved_compat")

	c.Assert(refused.ExitCode, qt.Not(qt.Equals), 0)
	c.Assert(refused.Stderr, qt.Contains, "ALTER TABLE \"public\".\"t\" SET SCHEMA \"app\"")
	c.Assert(refused.Stderr, qt.Contains, "To drop the table and create the new one, pass PTAH_RECREATE_MOVED_TABLES=1")
	c.Assert(catalogReadBack(c, target, []string{"SELECT count(*)::text FROM public.t"}), qt.DeepEquals, [][]string{{"1"}})
}

// TestCompatSchemaApplyRecreatesAMovedTableE2E runs the drop and the create on
// the compatibility surface when the variable asks for it, and under the
// strict Community Edition policy, which plans what the pinned binary plans.
func TestCompatSchemaApplyRecreatesAMovedTableE2E(t *testing.T) {
	rows := []struct {
		name   string
		prefix string
		env    string
	}{
		{name: "PTAH_RECREATE_MOVED_TABLES", prefix: "ptah_moved_compat_var", env: "PTAH_RECREATE_MOVED_TABLES=1"},
		{name: "PTAH_ATLAS_STRICT_COMPAT", prefix: "ptah_moved_compat_strict", env: "PTAH_ATLAS_STRICT_COMPAT=1"},
	}
	for _, row := range rows {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)

			applied, target := compatMovedTableApply(c, row.prefix, row.env)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(catalogReadBack(c, target, []string{
				"SELECT count(*)::text FROM app.t",
				"SELECT (to_regclass('public.t') IS NULL)::text",
			}), qt.DeepEquals, [][]string{{"0"}, {"true"}})
		})
	}
}
