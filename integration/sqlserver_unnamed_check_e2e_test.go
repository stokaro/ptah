//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlServerUnnamedCheckModels declares table items with two unnamed table
// CHECKs, one on column n and one on n and m.
const sqlServerUnnamedCheckModels = `package models

//ptah:schema:table name="items"
type Item struct {
	//ptah:schema:field name="id" type="INT" primary="true"
	ID int
	//ptah:schema:field name="n" type="INT"
	N int
	//ptah:schema:field name="m" type="INT"
	M int
	//ptah:schema:constraint type="CHECK" check="n > 0"
	_ int
	//ptah:schema:constraint type="CHECK" check="n < m"
	_ int
}
`

// sqlServerChecks lists the CHECKs of the database as
// `<name> <is_system_named> <definition>`, ordered by name.
const sqlServerChecks = "SELECT COALESCE(STRING_AGG(name + ' ' + CAST(is_system_named AS varchar(1)) + ' ' + definition, ',') " +
	"WITHIN GROUP (ORDER BY name), '') FROM sys.check_constraints"

// sqlServerCheckStates lists the CHECKs of the database as
// `<is_system_named> <definition>`, ordered by definition, which leaves out
// the names the server chose: they differ from one database to the next.
const sqlServerCheckStates = "SELECT COALESCE(STRING_AGG(CAST(is_system_named AS varchar(1)) + ' ' + definition, ',') " +
	"WITHIN GROUP (ORDER BY definition), '') FROM sys.check_constraints"

// sqlServerUnnamedCheckDatabase is an empty SQL Server database and a
// directory holding sqlServerUnnamedCheckModels.
func sqlServerUnnamedCheckDatabase(c *qt.C) (database, models string) {
	c.Helper()
	database = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	models = filepath.Join(c.TempDir(), "models")
	c.Assert(os.MkdirAll(models, 0o750), qt.IsNil)
	c.Assert(os.WriteFile(filepath.Join(models, "models.go"), []byte(sqlServerUnnamedCheckModels), 0o600), qt.IsNil)
	return database, models
}

// TestSQLServerUnnamedCheckE2E applies the entity to an empty SQL Server
// database with the shipped binary, reads the CHECKs back from
// sys.check_constraints, and plans again, which finds the schema synced.
//
// Left unnamed, SQL Server names a CHECK with a hash -- measured on SQL Server
// 2025, CHECK (n > 0) on items is held as CK__items__n__4CA06362 -- so no
// comparison finds the declaration under it, and every plan adds the CHECK
// again and drops the one the server named (stokaro/ptah#7311). Ptah writes
// the names a schema file read for SQL Server gives the same CHECKs.
func TestSQLServerUnnamedCheckE2E(t *testing.T) {
	c := qt.New(t)
	database, models := sqlServerUnnamedCheckDatabase(c)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--root-dir", models, "--auto-approve")
	held := heldColumns(c, database, sqlServerChecks)
	again := runPtahIn(c, "schema", "apply", "--db-url", database, "--root-dir", models, "--dry-run")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(held, qt.Equals, "items_check 0 ([n]<[m]),items_n_check 0 ([n]>(0))")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// TestSQLServerServerNamedCheckE2E plans the entity against a database whose
// table an earlier apply created with the CHECKs unnamed, so the server named
// each one with a hash. A CHECK the server holds under its own name pairs with
// the declaration of its condition, which the server spells as it holds the
// CHECK, and is neither dropped nor added; a held condition the entity does
// not declare is replaced by the declared one under the name Ptah writes.
func TestSQLServerServerNamedCheckE2E(t *testing.T) {
	tests := []struct {
		name string
		// held are the CHECK conditions items holds, each added unnamed.
		held []string
		want string
		// drops counts the server-named CHECKs the plan drops.
		drops int
	}{
		{
			name: "the held conditions are the declared ones",
			held: []string{"n > 0", "n < m"},
			want: "Schema is synced, no changes to be made.",
		},
		{
			name:  "a held condition differs",
			held:  []string{"n > 1", "n < m"},
			want:  "ALTER TABLE [items] ADD CONSTRAINT [items_n_check] CHECK (n > 0);",
			drops: 1,
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, models := sqlServerUnnamedCheckDatabase(c)
			statements := []string{"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL, m INT NULL)"}
			for _, condition := range test.held {
				statements = append(statements, "ALTER TABLE items ADD CHECK ("+condition+")")
			}
			execOn(c, database, statements...)

			states := heldColumns(c, database, sqlServerCheckStates)
			plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--root-dir", models, "--dry-run")

			c.Assert(states, qt.Contains, "1 ([n]<[m])")
			c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
			c.Assert(plan.Stdout, qt.Contains, test.want)
			c.Assert(strings.Count(plan.Stdout, "DROP CONSTRAINT [CK__items__"), qt.Equals, test.drops)
		})
	}
}

// TestSQLServerServerNamedCheckDescriptionE2E describes a database whose
// CHECK the server named, with schema inspect, and plans the description back
// against that database, which finds it synced. The description writes the
// CHECK under the name Ptah writes, items_n_check, since the server's name,
// CK__items__n__4CA06362 or similar, differs from one database to the next.
// The comparison pairs that declared name with the server's CHECK of the same
// condition; paired by name alone, the description plans to drop the CHECK
// and add it again on the database it came from.
func TestSQLServerServerNamedCheckDescriptionE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerUnnamedCheckDatabase(c)
	execOn(c, database,
		"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL)",
		"ALTER TABLE items ADD CHECK (n > 0)",
	)
	description := filepath.Join(c.TempDir(), "schema.sql")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	c.Assert(os.WriteFile(description, []byte(inspected.Stdout), 0o600), qt.IsNil)
	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", description, "--dry-run")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "CONSTRAINT [items_n_check] CHECK (([n]>(0)))")
	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
