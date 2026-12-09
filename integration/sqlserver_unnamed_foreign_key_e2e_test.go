//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlServerUnnamedForeignKeyCases are Go entities whose foreign key from
// orders to documents carries no name, declared on the field and as a table
// constraint. The plan names each fk_orders_doc_id.
var sqlServerUnnamedForeignKeyCases = []struct {
	name   string
	models string
}{
	{
		name: "on a field",
		models: `package models

//ptah:schema:table name="documents"
type Document struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
}

//ptah:schema:table name="orders"
type Order struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
	//ptah:schema:field name="doc_id" type="INTEGER" not_null="true" foreign="documents(id)"
	DocID int64
}
`,
	},
	{
		name: "as a table constraint",
		models: `package models

//ptah:schema:table name="documents"
type Document struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
}

//ptah:schema:table name="orders"
//ptah:schema:constraint type="FOREIGN KEY" columns="doc_id" foreign_table="documents" foreign_column="id"
type Order struct {
	//ptah:schema:field name="id" type="INTEGER" primary="true"
	ID int64
	//ptah:schema:field name="doc_id" type="INTEGER" not_null="true"
	DocID int64
}
`,
	},
}

// TestSQLServerUnnamedForeignKeyE2E applies each declaration to an empty SQL
// Server database with the shipped binary, reads the foreign key back from
// sys.foreign_keys, and plans again, which finds the schema synced.
//
// The comparison asks the server how it compares every name before the plan
// names the foreign key, and refuses an answer that leaves out a name the
// named declaration carries. Without the plan's name among the names asked
// about, the first apply stops with: identifier semantics snapshot does not
// resolve "fk_orders_doc_id" (stokaro/ptah#7309).
func TestSQLServerUnnamedForeignKeyE2E(t *testing.T) {
	const foreignKeys = "SELECT COALESCE(STRING_AGG(fk.name + ' ' + OBJECT_NAME(fk.parent_object_id) + '(' + pc.name + ') -> ' + " +
		"OBJECT_NAME(fk.referenced_object_id) + '(' + rc.name + ')', ',') WITHIN GROUP (ORDER BY fk.name), '') " +
		"FROM sys.foreign_keys fk " +
		"JOIN sys.foreign_key_columns fkc ON fkc.constraint_object_id = fk.object_id " +
		"JOIN sys.columns pc ON pc.object_id = fkc.parent_object_id AND pc.column_id = fkc.parent_column_id " +
		"JOIN sys.columns rc ON rc.object_id = fkc.referenced_object_id AND rc.column_id = fkc.referenced_column_id"
	for _, test := range sqlServerUnnamedForeignKeyCases {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
				"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
			models := filepath.Join(c.TempDir(), "models")
			c.Assert(os.MkdirAll(models, 0o750), qt.IsNil)
			c.Assert(os.WriteFile(filepath.Join(models, "models.go"), []byte(test.models), 0o600), qt.IsNil)

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--root-dir", models, "--auto-approve")
			held := heldColumns(c, database, foreignKeys)
			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--root-dir", models, "--dry-run")

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(held, qt.Equals, "fk_orders_doc_id orders(doc_id) -> documents(id)")
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}
