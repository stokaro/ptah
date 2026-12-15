//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/dbtarget"
)

// sqlServerKeyRenameHeld is a table whose key carries a name and a table with
// a foreign key over it, each holding a row.
var sqlServerKeyRenameHeld = []string{
	"CREATE TABLE dbo.rich (id int CONSTRAINT rich_pkey PRIMARY KEY)",
	"CREATE TABLE dbo.child (id int CONSTRAINT child_pkey PRIMARY KEY, rich_id int CONSTRAINT child_rich_fk REFERENCES dbo.rich (id))",
	"INSERT INTO dbo.rich VALUES (1)",
	"INSERT INTO dbo.child VALUES (1, 1)",
}

// sqlServerServerNamedKeyHeld is sqlServerKeyRenameHeld with a key on rich
// that nobody named, so the server names it PK__rich__ and a hash.
var sqlServerServerNamedKeyHeld = []string{
	"CREATE TABLE dbo.rich (id int PRIMARY KEY)",
	"CREATE TABLE dbo.child (id int CONSTRAINT child_pkey PRIMARY KEY, rich_id int CONSTRAINT child_rich_fk REFERENCES dbo.rich (id))",
	"INSERT INTO dbo.rich VALUES (1)",
	"INSERT INTO dbo.child VALUES (1, 1)",
}

// sqlServerKeyRenameReads reads the key names of both tables, with the flag
// that says the server chose them, and the rows of both. A name the server
// chose keeps only its first 8 characters, since the hash after them differs
// by database.
var sqlServerKeyRenameReads = []string{
	"SELECT CASE is_system_named WHEN 1 THEN LEFT(name, 8) ELSE name END + ' ' + CAST(is_system_named AS nvarchar(1))" +
		" FROM sys.key_constraints WHERE parent_object_id IN (OBJECT_ID(N'dbo.rich'), OBJECT_ID(N'dbo.child'))",
	"SELECT name FROM sys.foreign_keys WHERE parent_object_id = OBJECT_ID(N'dbo.child')",
	"SELECT CAST(COUNT(*) AS nvarchar(10)) FROM dbo.rich JOIN dbo.child ON child.rich_id = rich.id",
}

// sqlServerKeyRenameDatabase is a scratch database holding held, and the path
// of a file holding schema.
func sqlServerKeyRenameDatabase(c *qt.C, held []string, schema string) (database, file string) {
	c.Helper()
	database = createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.SQLServer),
		"ALTER DATABASE %[1]s SET SINGLE_USER WITH ROLLBACK IMMEDIATE; DROP DATABASE %[1]s", replaceSQLServerDatabase)
	conn := connectDevDialect(c, database)
	for _, statement := range held {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	file = filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	return database, file
}

// A schema that names the key rich_pk where the database holds rich_pkey
// plans a rename (stokaro/ptah#7172). Without it the comparison reads the two
// as synced, and the database keeps a name that a migration written against
// the schema does not find. The key keeps its columns, so the foreign key over
// it and the rows stay, and a second apply plans nothing.
func TestApplySQLServerRenamesADeclaredPrimaryKeyNameE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerKeyRenameDatabase(c, sqlServerKeyRenameHeld,
		"CREATE TABLE rich (id int NOT NULL, CONSTRAINT rich_pk PRIMARY KEY (id));\n"+
			"CREATE TABLE child (id int CONSTRAINT child_pkey PRIMARY KEY, rich_id int CONSTRAINT child_rich_fk REFERENCES rich (id));\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "sp_rename")
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP CONSTRAINT")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerKeyRenameReads), qt.DeepEquals, [][]string{
		{"child_pkey 0", "rich_pk 0"}, {"child_rich_fk"}, {"1"},
	})
}

// The control: a schema that names no key keeps the name the database holds,
// so the comparison does not read every unnamed declaration as a rename.
func TestApplySQLServerKeepsTheHeldPrimaryKeyNameE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerKeyRenameDatabase(c, sqlServerKeyRenameHeld,
		"CREATE TABLE rich (id int NOT NULL, PRIMARY KEY (id));\n"+
			"CREATE TABLE child (id int CONSTRAINT child_pkey PRIMARY KEY, rich_id int CONSTRAINT child_rich_fk REFERENCES rich (id));\n")

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerKeyRenameReads), qt.DeepEquals, [][]string{
		{"child_pkey 0", "rich_pkey 0"}, {"child_rich_fk"}, {"1"},
	})
}

// A schema that names the key rich_pk where the server named it, PK__rich__
// and a hash, renames it too. The author wrote rich_pk, and a name the server
// chose is one nobody declared, so only the rename makes the database agree
// with the schema. The foreign key over the key and the rows stay, and a
// second apply plans nothing.
func TestApplySQLServerRenamesAServerNamedPrimaryKeyE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerKeyRenameDatabase(c, sqlServerServerNamedKeyHeld,
		"CREATE TABLE rich (id int NOT NULL, CONSTRAINT rich_pk PRIMARY KEY (id));\n"+
			"CREATE TABLE child (id int CONSTRAINT child_pkey PRIMARY KEY, rich_id int CONSTRAINT child_rich_fk REFERENCES rich (id));\n")
	args := []string{"schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve"}

	applied := runPtahIn(c, args...)
	again := runPtahIn(c, args...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "sp_rename")
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP CONSTRAINT")
	c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
	c.Assert(again.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerKeyRenameReads), qt.DeepEquals, [][]string{
		{"child_pkey 0", "rich_pk 0"}, {"child_rich_fk"}, {"1"},
	})
}

// The control: the description of a database whose key the server named, read
// by db read and applied back, plans nothing. The description writes that key
// with no name, as its declaration was, and keeps the name the author gave the
// child's key. The unnamed key pairs with the server's, so the key keeps the
// server's name, the foreign key over it stays, and so do the rows. Written as
// rich_pkey, the name Ptah writes for an unnamed key of a schema file, the
// description renames the key on the database it came from.
func TestApplySQLServerKeepsAServerNamedPrimaryKeyItsDescriptionDeclaresE2E(t *testing.T) {
	c := qt.New(t)
	database, file := sqlServerKeyRenameDatabase(c, sqlServerServerNamedKeyHeld, "")
	read := runPtahIn(c, "db", "read", "--db-url", database)
	c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
	c.Assert(os.WriteFile(file, []byte(read.Stdout), 0o600), qt.IsNil)

	applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")

	c.Assert(read.Stdout, qt.Contains, "CREATE TABLE [rich] (\n  [id] INT NOT NULL,\n  PRIMARY KEY CLUSTERED ([id])\n);")
	c.Assert(read.Stdout, qt.Contains, "CONSTRAINT [child_pkey] PRIMARY KEY CLUSTERED")
	c.Assert(read.Stdout, qt.Not(qt.Contains), "rich_pkey")
	c.Assert(read.Stdout, qt.Not(qt.Contains), "PK__")
	c.Assert(applied.Stdout, qt.Not(qt.Contains), "sp_rename")
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
	c.Assert(catalogReadBack(c, database, sqlServerKeyRenameReads), qt.DeepEquals, [][]string{
		{"PK__rich 1", "child_pkey 0"}, {"child_rich_fk"}, {"1"},
	})
}
