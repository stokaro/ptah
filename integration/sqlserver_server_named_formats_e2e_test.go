//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

// sqlServerServerNamedTables creates, in database, a table whose primary key
// and CHECK SQL Server named itself beside a UNIQUE its author named, and a
// table whose composite primary key the server named.
func sqlServerServerNamedTables(c *qt.C, database string) {
	c.Helper()
	execOn(c, database,
		"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL, m INT NULL, CONSTRAINT items_m_key UNIQUE (m))",
		"ALTER TABLE items ADD CHECK (n > 0)",
		"CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b))",
	)
}

// writeDescription writes text into a fresh directory under name and answers
// its path.
func writeDescription(c *qt.C, name, text string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(path, []byte(text), 0o600), qt.IsNil)
	return path
}

// TestSQLServerServerNamedDescriptionFormatsE2E describes a database whose
// primary keys and CHECK SQL Server named itself with schema inspect, in each
// format it writes, and plans each description back against that database,
// which finds it synced. A description writes such a constraint with no name,
// as its declaration was, and the reader of each format names it as Ptah names
// an unnamed constraint, a name the comparison does not take as written. Taken
// as written, the HCL description plans
// `EXEC sp_rename N'[dbo].[CK__items__n__5EBF139D]', N'items_check', N'OBJECT'`
// against the database it came from, and the DBML one is refused for a name it
// would create.
func TestSQLServerServerNamedDescriptionFormatsE2E(t *testing.T) {
	tests := []struct {
		format string
		file   string
	}{
		{format: "hcl", file: "schema.hcl"},
		{format: "dbml", file: "schema.dbml"},
		{format: "sql", file: "schema.sql"},
	}
	for _, test := range tests {
		t.Run(test.format, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerUnnamedCheckDatabase(c)
			sqlServerServerNamedTables(c, database)

			inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", test.format)
			description := writeDescription(c, test.file, inspected.Stdout)
			plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", description, "--dry-run")
			keys := heldColumns(c, database, sqlServerKeys)
			checks := heldColumns(c, database, sqlServerCheckStates)

			c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CK__")
			c.Assert(inspected.Stdout, qt.Not(qt.Contains), "PK__")
			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
			c.Assert(keys, qt.Matches, `items PK__items__[0-9A-F]+ 1,pairs PK__pairs__[0-9A-F]+ 1`)
			c.Assert(checks, qt.Equals, "1 ([n]>(0))")
		})
	}
}

// TestSQLServerServerNamedCompatDescriptionE2E is the same round trip through
// the compatibility binary: ptah-compat schema inspect writes HCL, and
// ptah-compat schema apply --to the file plans nothing against the database
// the file describes.
func TestSQLServerServerNamedCompatDescriptionE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerUnnamedCheckDatabase(c)
	sqlServerServerNamedTables(c, database)

	inspected := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()}, "schema", "inspect", "-u", database)
	description := writeDescription(c, "schema.hcl", inspected.Stdout)
	plan := clirun.Run(c, clirun.Compat, clirun.Options{Dir: c.TempDir()},
		"schema", "apply", "-u", database, "--to", "file://"+filepath.ToSlash(description), "--dry-run")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CK__")
	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced")
	c.Assert(plan.Stdout, qt.Not(qt.Contains), "sp_rename")
}

// TestSQLServerServerNamedCheckHCLRenameE2E is the control: an HCL check block
// labeled items_n_check, over the CHECK SQL Server named itself, renames that
// CHECK to the label. The CHECK reads back under it and the next plan is
// synced.
func TestSQLServerServerNamedCheckHCLRenameE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerUnnamedCheckDatabase(c)
	execOn(c, database,
		"CREATE TABLE items (id INT NOT NULL CONSTRAINT items_pkey PRIMARY KEY, n INT NULL)",
		"ALTER TABLE items ADD CHECK (n > 0)",
	)
	schema := writeDescription(c, "schema.hcl", `table "items" {
  schema = schema.dbo
  column "id" {
    type = int
  }
  column "n" {
    type = int
    null = true
  }
  primary_key "items_pkey" {
    columns = [column.id]
  }
  check "items_n_check" {
    expr = "([n]>(0))"
  }
}
schema "dbo" {}
`)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
	checks := heldColumns(c, database, sqlServerChecks)
	again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "EXEC sp_rename N'[dbo].[CK__items__n__")
	c.Assert(checks, qt.Equals, "items_n_check 0 ([n]>(0))")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
