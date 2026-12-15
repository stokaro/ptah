//go:build integration

package integration_test

import (
	"database/sql"
	"testing"

	qt "github.com/frankban/quicktest"
)

// sqlServerKeyConstraintNames reads the name of each primary key and unique
// constraint of table dbo.rich, in name order.
func sqlServerKeyConstraintNames(c *qt.C, db *sql.DB) []string {
	c.Helper()
	rows, err := db.QueryContext(c.Context(),
		`SELECT name FROM sys.key_constraints WHERE parent_object_id = OBJECT_ID(N'dbo.rich') ORDER BY name`)
	c.Assert(err, qt.IsNil)
	defer func() { c.Assert(rows.Close(), qt.IsNil) }()
	names := make([]string, 0)
	for rows.Next() {
		var name string
		c.Assert(rows.Scan(&name), qt.IsNil)
		names = append(names, name)
	}
	c.Assert(rows.Err(), qt.IsNil)
	return names
}

// TestSQLServerInspectedSQLKeepsTheKeyNamesE2E inspects a database into SQL
// and applies the document to an empty database. The copy holds the primary
// key under the name the source holds, and the document plans nothing against
// the source.
//
// Without the name in the description the copy held rich_pkey, the name Ptah
// gives a key nobody named, and a DROP CONSTRAINT rich_pk written against the
// source failed on it (stokaro/ptah#7113).
func TestSQLServerInspectedSQLKeepsTheKeyNamesE2E(t *testing.T) {
	c := qt.New(t)
	source, sourceDB := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, sourceDB,
		"CREATE TABLE dbo.rich (id int CONSTRAINT rich_pk PRIMARY KEY, u int CONSTRAINT rich_u_uq UNIQUE)")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	document := writeDeclaredSchemaFile(c, "schema.sql", inspected.Stdout)

	planned := runPtahIn(c, "schema", "apply", "--db-url", source, "--dry-run", "--schema-file", document)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	copied, copiedDB := declaredSQLServerDatabase(c)
	applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--auto-approve", "--schema-file", document)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	c.Assert(sqlServerKeyConstraintNames(c, copiedDB), qt.DeepEquals, sqlServerKeyConstraintNames(c, sourceDB))
	c.Assert(sqlServerKeyConstraintNames(c, copiedDB), qt.DeepEquals, []string{"rich_pk", "rich_u_uq"})
}

// TestSQLServerInspectedSQLKeepsAKeyIntoAnotherSchemaE2E inspects dbo, which
// holds a key into app.t, into SQL. The document writes the key into
// [app].[t], plans nothing against the database it came from, and applies to
// a database that holds app.t.
//
// Without SQL Server among the dialects whose keys may leave a description,
// the inspect failed with `references unknown table "app.t"`
// (stokaro/ptah#7150).
func TestSQLServerInspectedSQLKeepsAKeyIntoAnotherSchemaE2E(t *testing.T) {
	c := qt.New(t)
	schemaAndKey := []string{
		"CREATE SCHEMA app",
		"CREATE TABLE app.t (id int CONSTRAINT t_pk PRIMARY KEY)",
		"CREATE TABLE dbo.u (id int CONSTRAINT u_pk PRIMARY KEY, t_id int CONSTRAINT u_t_fk REFERENCES app.t (id))",
	}
	source, sourceDB := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, sourceDB, schemaAndKey...)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	c.Assert(inspected.Stdout, qt.Contains,
		"ALTER TABLE [dbo].[u] ADD CONSTRAINT [u_t_fk] FOREIGN KEY ([t_id]) REFERENCES [app].[t] ([id]);")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "CREATE TABLE [app].[t]")
	document := writeDeclaredSchemaFile(c, "schema.sql", inspected.Stdout)

	planned := runPtahIn(c, "schema", "apply", "--db-url", source, "--dry-run", "--schema-file", document)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	copied, copiedDB := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, copiedDB, schemaAndKey[:2]...)
	applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--auto-approve", "--schema-file", document)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	var referenced string
	c.Assert(copiedDB.QueryRowContext(c.Context(),
		`SELECT OBJECT_SCHEMA_NAME(referenced_object_id) + '.' + OBJECT_NAME(referenced_object_id)
		FROM sys.foreign_keys WHERE name = N'u_t_fk'`).Scan(&referenced), qt.IsNil)
	c.Assert(referenced, qt.Equals, "app.t")
}

// TestSQLServerInspectedSQLKeepsAUnicodeDefaultE2E inspects a column whose
// default is the Unicode constant N'日本' into SQL and applies the document to
// an empty database. The document writes the constant with its N, plans
// nothing against the source, and a row the copy fills with the default holds
// 日本.
//
// Without the N the copy stored the default as ('??'), since the server reads
// a constant without it in the code page of the database's collation, and a
// row took two question marks (stokaro/ptah#7113).
func TestSQLServerInspectedSQLKeepsAUnicodeDefaultE2E(t *testing.T) {
	c := qt.New(t)
	source, sourceDB := declaredSQLServerDatabase(c)
	declaredSQLServerExec(c, sourceDB, "CREATE TABLE dbo.uni (id int CONSTRAINT uni_pk PRIMARY KEY, code nvarchar(5) DEFAULT N'日本')")

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", "sql")
	c.Assert(inspected.ExitCode, qt.Equals, 0, qt.Commentf("stderr:\n%s", inspected.Stderr))
	heldCollation := heldColumns(c, source, "SELECT collation_name FROM sys.columns WHERE object_id = OBJECT_ID('dbo.uni') AND name = 'code'")
	c.Assert(inspected.Stdout, qt.Contains, "[code] NVARCHAR(5) COLLATE "+heldCollation+" DEFAULT N'日本'")
	document := writeDeclaredSchemaFile(c, "schema.sql", inspected.Stdout)

	planned := runPtahIn(c, "schema", "apply", "--db-url", source, "--dry-run", "--schema-file", document)
	c.Assert(planned.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", planned.Stdout, planned.Stderr))
	c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n")

	copied, copiedDB := declaredSQLServerDatabase(c)
	var collation string
	c.Assert(copiedDB.QueryRowContext(c.Context(), `SELECT CONVERT(nvarchar(128), DATABASEPROPERTYEX(DB_NAME(), 'Collation'))`).Scan(&collation), qt.IsNil)
	c.Assert(collation, qt.Not(qt.Contains), "UTF8", qt.Commentf("a UTF-8 collation keeps 日本 without the N"))
	applied := runPtahIn(c, "schema", "apply", "--db-url", copied, "--auto-approve", "--schema-file", document)
	c.Assert(applied.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", applied.Stdout, applied.Stderr))
	declaredSQLServerExec(c, copiedDB, "INSERT INTO dbo.uni (id) VALUES (1)")
	var code string
	c.Assert(copiedDB.QueryRowContext(c.Context(), `SELECT code FROM dbo.uni`).Scan(&code), qt.IsNil)
	c.Assert(code, qt.Equals, "日本")
}
