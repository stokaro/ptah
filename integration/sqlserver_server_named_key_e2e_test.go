//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/sqlservername"
)

// sqlServerKeys lists the primary keys of the database as
// `<table> <name> <is_system_named>`, ordered by table, leaving out the tables
// Ptah keeps its apply log and migration history in.
const sqlServerKeys = "SELECT COALESCE(STRING_AGG(k, ',') WITHIN GROUP (ORDER BY k), '') FROM (" +
	"SELECT OBJECT_NAME(parent_object_id) + ' ' + name + ' ' + CAST(is_system_named AS varchar(1)) AS k " +
	"FROM sys.key_constraints WHERE type = 'PK' AND OBJECT_NAME(parent_object_id) NOT LIKE 'ptah[_]%' " +
	"AND OBJECT_NAME(parent_object_id) NOT LIKE 'schema[_]migrations%') AS keys"

// sqlServerForeignKeyTargets lists each foreign key of the database with the
// name of the key index it references, as `<foreign key> -> <index>`.
const sqlServerForeignKeyTargets = "SELECT COALESCE(STRING_AGG(fk.name + ' -> ' + i.name, ',') WITHIN GROUP (ORDER BY fk.name), '') " +
	"FROM sys.foreign_keys fk JOIN sys.indexes i ON i.object_id = fk.referenced_object_id AND i.index_id = fk.key_index_id"

// sqlServerSchemaFile writes text as a SQL schema file and answers its path.
func sqlServerSchemaFile(c *qt.C, text string) string {
	c.Helper()
	schema := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(schema, []byte(text), 0o600), qt.IsNil)
	return schema
}

// TestSQLServerServerNamedKeyRenameE2E applies a schema that names a primary
// key SQL Server named itself, PK__items__3213E83F1435EC19 or similar. The
// author asked for the name, so the apply renames the key with sp_rename, the
// key reads back under the written name, a foreign key over it references the
// renamed key, the next plan finds the schema synced, and a statement that
// drops the key by that name succeeds. That holds for the name Ptah writes for
// an unnamed key too, plain or cut short with a hash for a long table, and for
// a composite key. Kept under the server's name, the plan reads synced and the
// DROP CONSTRAINT fails with error 3728.
func TestSQLServerServerNamedKeyRenameE2E(t *testing.T) {
	long := strings.Repeat("t", 126)
	cut := sqlservername.PrimaryKey(long)
	tests := []struct {
		name string
		// held creates the tables, each key unnamed.
		held   []string
		schema string
		// keys is what sqlServerKeys reads after the apply.
		keys string
		// references is what sqlServerForeignKeyTargets reads after it.
		references string
		// drop drops the key by its written name, after what holds it.
		drop []string
	}{
		{
			name: "the name Ptah writes for an unnamed key",
			held: []string{
				"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL)",
				"CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id))",
			},
			schema: "CREATE TABLE items (id INT NOT NULL, n INT NULL, CONSTRAINT items_pkey PRIMARY KEY (id));\n" +
				"CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id));\n",
			keys:       "child child_pkey 0,items items_pkey 0",
			references: "fk_child_item -> items_pkey",
			drop:       []string{"ALTER TABLE child DROP CONSTRAINT fk_child_item", "ALTER TABLE items DROP CONSTRAINT items_pkey"},
		},
		{
			name: "another name",
			held: []string{
				"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL)",
				"CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id))",
			},
			schema: "CREATE TABLE items (id INT NOT NULL, n INT NULL, CONSTRAINT items_pk PRIMARY KEY (id));\n" +
				"CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id));\n",
			keys:       "child child_pkey 0,items items_pk 0",
			references: "fk_child_item -> items_pk",
			drop:       []string{"ALTER TABLE child DROP CONSTRAINT fk_child_item", "ALTER TABLE items DROP CONSTRAINT items_pk"},
		},
		{
			name:   "a composite key",
			held:   []string{"CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b))"},
			schema: "CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, CONSTRAINT pairs_pkey PRIMARY KEY (a, b));\n",
			keys:   "pairs pairs_pkey 0",
			drop:   []string{"ALTER TABLE pairs DROP CONSTRAINT pairs_pkey"},
		},
		{
			name:   "the cut-short name Ptah writes for a long table",
			held:   []string{"CREATE TABLE " + long + " (id INT NOT NULL PRIMARY KEY)"},
			schema: "CREATE TABLE " + long + " (id INT NOT NULL, CONSTRAINT " + cut + " PRIMARY KEY (id));\n",
			keys:   long + " " + cut + " 0",
			drop:   []string{"ALTER TABLE " + long + " DROP CONSTRAINT " + cut},
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database, _ := sqlServerUnnamedCheckDatabase(c)
			execOn(c, database, test.held...)
			schema := sqlServerSchemaFile(c, test.schema)

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
			keys := heldColumns(c, database, sqlServerKeys)
			references := heldColumns(c, database, sqlServerForeignKeyTargets)
			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--dry-run")
			execOn(c, database, test.drop...)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "EXEC sp_rename N'[PK__")
			c.Assert(applied.Stdout, qt.Not(qt.Contains), "DROP CONSTRAINT")
			c.Assert(keys, qt.Equals, test.keys)
			c.Assert(references, qt.Equals, test.references)
			c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
			c.Assert(again.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
		})
	}
}

// TestSQLServerServerNamedKeyDescriptionE2E describes a database whose
// primary keys the server named, a column's and a composite one, with schema
// inspect, and plans the description back against that database, which finds
// it synced. The description writes each key with no name, as it was
// declared. Written as items_pkey, the name Ptah writes for an unnamed key of a
// schema file, the description renames the key on the database it came from.
func TestSQLServerServerNamedKeyDescriptionE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerUnnamedCheckDatabase(c)
	execOn(c, database,
		"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL)",
		"CREATE TABLE pairs (a INT NOT NULL, b INT NOT NULL, PRIMARY KEY (a, b))",
	)

	inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", "sql")
	description := sqlServerSchemaFile(c, inspected.Stdout)
	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", description, "--dry-run")

	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, "PRIMARY KEY CLUSTERED ([id])")
	c.Assert(inspected.Stdout, qt.Contains, "PRIMARY KEY CLUSTERED ([a], [b])")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "_pkey")
	c.Assert(inspected.Stdout, qt.Not(qt.Contains), "PK__")
	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}

// TestSQLServerServerNamedRenameRollbackE2E generates the migration that names
// the primary key and the CHECK SQL Server named itself, applies it, and rolls
// it back. The rollback renames the key back, since rebuilding it would stop at
// the foreign key over it, and restores the CHECK unnamed, so the server names
// it again and reads it is_system_named 1. A schema that leaves both unnamed
// then plans synced. Renamed back, the CHECK reads is_system_named 0, and that
// schema plans to drop it and add it again.
func TestSQLServerServerNamedRenameRollbackE2E(t *testing.T) {
	c := qt.New(t)
	database, _ := sqlServerUnnamedCheckDatabase(c)
	execOn(c, database,
		"CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL)",
		"ALTER TABLE items ADD CHECK (n > 0)",
		"CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id))",
	)
	const child = "CREATE TABLE child (id INT NOT NULL CONSTRAINT child_pkey PRIMARY KEY, item_id INT NULL CONSTRAINT fk_child_item REFERENCES items (id));\n"
	named := sqlServerSchemaFile(c,
		"CREATE TABLE items (id INT NOT NULL, n INT NULL, CONSTRAINT items_pkey PRIMARY KEY (id), CONSTRAINT items_n_check CHECK (n > 0));\n"+child)
	unnamed := sqlServerSchemaFile(c, "CREATE TABLE items (id INT NOT NULL PRIMARY KEY, n INT NULL, CHECK (n > 0));\n"+child)
	migrations := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(migrations, 0o750), qt.IsNil)
	keyBefore := heldColumns(c, database, sqlServerKeys)

	generated := runPtahIn(c, "migrations", "generate", "--db-url", database, "--schema-file", named, "--migrations-dir", migrations, "--name", "rename")
	up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)
	keysUp := heldColumns(c, database, sqlServerKeys)
	checksUp := heldColumns(c, database, sqlServerChecks)
	down := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir(), Stdin: "YES\n"},
		"migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0")
	keysDown := heldColumns(c, database, sqlServerKeys)
	checksDown := heldColumns(c, database, sqlServerCheckStates)
	references := heldColumns(c, database, sqlServerForeignKeyTargets)
	plan := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", unnamed, "--dry-run")

	serverKey := strings.TrimSuffix(strings.TrimPrefix(keyBefore, "child child_pkey 0,items "), " 1")
	c.Assert(keyBefore, qt.Matches, `child child_pkey 0,items PK__items__[0-9A-F]+ 1`)
	c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
	c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
	c.Assert(keysUp, qt.Equals, "child child_pkey 0,items items_pkey 0")
	c.Assert(checksUp, qt.Equals, "items_n_check 0 ([n]>(0))")
	c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
	c.Assert(keysDown, qt.Equals, "child child_pkey 0,items "+serverKey+" 0")
	c.Assert(checksDown, qt.Equals, "1 ([n]>(0))")
	c.Assert(references, qt.Equals, "fk_child_item -> "+serverKey)
	c.Assert(plan.ExitCode, qt.Equals, 0, historyComment(plan))
	c.Assert(plan.Stdout, qt.Contains, "Schema is synced, no changes to be made.")
}
