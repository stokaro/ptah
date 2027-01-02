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

// secondaryEngineServers are the oldest and the newest MySQL line Ptah
// supports. A community server stores SECONDARY_ENGINE and NOT SECONDARY
// without the HeatWave engine they name, so these tests need no cluster.
var secondaryEngineServers = []struct {
	name   string
	server dbtarget.Engine
}{
	{name: "MySQL 8.4", server: dbtarget.MySQL84FoldedServer},
	{name: "MySQL 26.10", server: dbtarget.MySQLAdmin},
}

// secondaryEngineSources declare the table orders with the secondary engine
// RAPID and the column note kept out of it, in each format a schema is
// declared in.
var secondaryEngineSources = []struct{ name, file, flag, content string }{
	{name: "sql", file: "schema.sql", flag: "--schema-file",
		content: "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20) NOT SECONDARY) SECONDARY_ENGINE = RAPID COMMENT = 'x';\n"},
	{name: "hcl", file: "schema.hcl", flag: "--schema-file", content: `table "orders" {
  secondary_engine = RAPID
  comment          = "x"
  column "id" {
    type = bigint
  }
  column "note" {
    type      = varchar(20)
    null      = true
    secondary = false
  }
  primary_key {
    columns = [column.id]
  }
}
`},
	{name: "yaml", file: "schema.yaml", flag: "--schema-file", content: `tables:
  orders:
    comment: x
    platform:
      mysql:
        secondary_engine: RAPID
    columns:
      id:
        type: BIGINT
        primary: true
      note:
        type: VARCHAR(20)
        nullable: true
        platform:
          mysql:
            secondary: "false"
`},
	{name: "go", file: "orders.go", flag: "--root-dir", content: `package entities

//ptah:schema:table name="orders" comment="x" platform.mysql.secondary_engine="RAPID"
type Order struct {
	//ptah:schema:field name="id" type="BIGINT" primary="true"
	ID int64
	//ptah:schema:field name="note" type="VARCHAR(20)" platform.mysql.secondary="false"
	Note string
}
`},
}

// secondaryEngineOf reads what the server holds of the table orders in
// database: its secondary engine, and the type and the attributes of note.
func (s mysqlScratch) secondaryEngineOf(c *qt.C, database string) (engine, column string) {
	c.Helper()
	c.Assert(s.admin.QueryRowContext(c.Context(), "SELECT t.CREATE_OPTIONS, CONCAT(c.COLUMN_TYPE, ' ', c.EXTRA) "+
		"FROM information_schema.TABLES t JOIN information_schema.COLUMNS c ON c.TABLE_SCHEMA = t.TABLE_SCHEMA AND c.TABLE_NAME = t.TABLE_NAME "+
		"WHERE t.TABLE_SCHEMA = ? AND t.TABLE_NAME = 'orders' AND c.COLUMN_NAME = 'note'", database,
	).Scan(&engine, &column), qt.IsNil)
	return engine, column
}

// writeSecondarySchema writes content to file in a directory of the test's own and
// returns the file's path.
func writeSecondarySchema(c *qt.C, file, content string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), file)
	c.Assert(os.WriteFile(path, []byte(content), 0o600), qt.IsNil)
	return path
}

// TestSchemaApplyCreatesAMySQLSecondaryEngineE2E applies the table from each
// source to an empty database. The server holds both clauses and the table is
// not loaded, a second plan is empty, and the inspected SQL and HCL documents
// apply to an empty database as the same table.
func TestSchemaApplyCreatesAMySQLSecondaryEngineE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		for _, source := range secondaryEngineSources {
			t.Run(server.name+"/"+source.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.server)
				name, database := scratch.database(c, "secondary")
				path := writePartitionSource(c, source.file, source.flag, source.content, "mysql")

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, source.flag, path, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, source.flag, path, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				engine, column := scratch.secondaryEngineOf(c, name)
				c.Assert(engine, qt.Equals, `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`)
				c.Assert(column, qt.Equals, "varchar(20) NOT SECONDARY")
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

// TestSchemaInspectKeepsAMySQLSecondaryEngineE2E inspects a table with both
// clauses and applies each document to an empty database, which then holds
// them too.
func TestSchemaInspectKeepsAMySQLSecondaryEngineE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		for _, format := range []string{"sql", "hcl"} {
			t.Run(server.name+"/"+format, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.server)
				name, database := scratch.database(c, "secondary")
				copied, copyURL := scratch.database(c, "secondary_copy")
				built := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file",
					writeSecondarySchema(c, "schema.sql", secondaryEngineSources[0].content), "--auto-approve")
				c.Assert(built.ExitCode, qt.Equals, 0, historyComment(built))

				inspected := runPtahIn(c, "schema", "inspect", "--db-url", database, "--format", format)
				c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
				// An HCL document names the database its tables are in.
				document := strings.ReplaceAll(inspected.Stdout, name, copied)
				applied := runPtahIn(c, "schema", "apply", "--db-url", copyURL, "--schema-file",
					writeSecondarySchema(c, "inspected."+format, document), "--auto-approve")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				engine, column := scratch.secondaryEngineOf(c, copied)
				c.Assert(engine, qt.Equals, `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`)
				c.Assert(column, qt.Equals, "varchar(20) NOT SECONDARY")
			})
		}
	}
}

// secondaryEngineChanges change the table orders, which names the secondary
// engine RAPID and keeps note out of it, and say what the server holds then.
var secondaryEngineChanges = []struct{ name, declared, wantPlan, wantEngine, wantColumn string }{
	{name: "a wider column of a file without the clauses",
		declared:   "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(40)) COMMENT = 'x';\n",
		wantPlan:   "ALTER TABLE `orders` MODIFY COLUMN `note` VARCHAR(40) NOT SECONDARY;\n",
		wantEngine: `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`, wantColumn: "varchar(40) NOT SECONDARY"},
	{name: "another engine and a wider column",
		declared: "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(40) NOT SECONDARY) SECONDARY_ENGINE = OTHER COMMENT = 'x';\n",
		wantPlan: "ALTER TABLE `orders` SECONDARY_ENGINE = NULL;\nALTER TABLE `orders` MODIFY COLUMN `note` VARCHAR(40) NOT SECONDARY;\n" +
			"ALTER TABLE `orders` SECONDARY_ENGINE = OTHER;\n",
		wantEngine: `SECONDARY_ENGINE="OTHER" SECONDARY_LOAD="0"`, wantColumn: "varchar(40) NOT SECONDARY"},
	{name: "a stated absence of the engine",
		declared: "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20)) SECONDARY_ENGINE = NULL COMMENT = 'x';\n",
		wantPlan: "ALTER TABLE `orders` SECONDARY_ENGINE = NULL;\n", wantEngine: "", wantColumn: "varchar(20) NOT SECONDARY"},
}

// TestSchemaApplyChangesAMySQLSecondaryEngineE2E applies each change, reads
// what the server then holds, and plans nothing more.
func TestSchemaApplyChangesAMySQLSecondaryEngineE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		for _, change := range secondaryEngineChanges {
			t.Run(server.name+"/"+change.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.server)
				name, database := scratch.database(c, "secondary")
				built := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file",
					writeSecondarySchema(c, "schema.sql", secondaryEngineSources[0].content), "--auto-approve")
				c.Assert(built.ExitCode, qt.Equals, 0, historyComment(built))
				declared := writeSecondarySchema(c, "changed.sql", change.declared)

				applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", declared, "--auto-approve")
				planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", declared, "--dry-run")

				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, change.wantPlan, historyComment(applied))
				engine, column := scratch.secondaryEngineOf(c, name)
				c.Assert(engine, qt.Equals, change.wantEngine)
				c.Assert(column, qt.Equals, change.wantColumn)
				c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
				c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			})
		}
	}
}

// TestSchemaApplyPutsAMySQLColumnBackInTheSecondaryEngineE2E declares
// `secondary = true`, the one spelling that removes NOT SECONDARY.
func TestSchemaApplyPutsAMySQLColumnBackInTheSecondaryEngineE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			name, database := scratch.database(c, "secondary")
			built := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file",
				writeSecondarySchema(c, "schema.sql", secondaryEngineSources[0].content), "--auto-approve")
			c.Assert(built.ExitCode, qt.Equals, 0, historyComment(built))

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--auto-approve", "--schema-file", writeSecondarySchema(c, "schema.hcl",
				"table \"orders\" {\n  comment = \"x\"\n  column \"id\" {\n    type = bigint\n  }\n  column \"note\" {\n    type = varchar(20)\n"+
					"    null = true\n    secondary = true\n  }\n  primary_key {\n    columns = [column.id]\n  }\n}\n"))

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			engine, column := scratch.secondaryEngineOf(c, name)
			c.Assert(engine, qt.Equals, `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`)
			c.Assert(column, qt.Equals, "varchar(20) ")
		})
	}
}

// secondaryEngineRollbacks are migrations that change one or both clauses of
// the table orders, with what the server holds of it after the migration and,
// once it is rolled back, again.
var secondaryEngineRollbacks = []struct{ name, before, after, wantEngine, wantColumn, heldEngine, heldColumn string }{
	{name: "a named engine", before: "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20)) COMMENT = 'x';\n",
		after:      secondaryEngineSources[0].content,
		wantEngine: `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`, wantColumn: "varchar(20) NOT SECONDARY", heldEngine: "", heldColumn: "varchar(20) "},
	{name: "a cleared engine", before: secondaryEngineSources[0].content,
		after:      "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20)) SECONDARY_ENGINE = NULL COMMENT = 'x';\n",
		wantEngine: "", wantColumn: "varchar(20) NOT SECONDARY",
		heldEngine: `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`, heldColumn: "varchar(20) NOT SECONDARY"},
	{name: "another engine", before: secondaryEngineSources[0].content,
		after:      "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(40)) SECONDARY_ENGINE = OTHER COMMENT = 'x';\n",
		wantEngine: `SECONDARY_ENGINE="OTHER" SECONDARY_LOAD="0"`, wantColumn: "varchar(40) NOT SECONDARY",
		heldEngine: `SECONDARY_ENGINE="RAPID" SECONDARY_LOAD="0"`, heldColumn: "varchar(20) NOT SECONDARY"},
}

// TestMySQLSecondaryEngineMigrationRollsBackE2E generates each migration,
// applies it and rolls it back: the table then has the clauses it had.
func TestMySQLSecondaryEngineMigrationRollsBackE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		for _, migration := range secondaryEngineRollbacks {
			t.Run(server.name+"/"+migration.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, server.server)
				name, database := scratch.database(c, "secondary")
				built := runPtahIn(c, "schema", "apply", "--db-url", database, "--auto-approve", "--schema-file", writeSecondarySchema(c, "schema.sql", migration.before))
				c.Assert(built.ExitCode, qt.Equals, 0, historyComment(built))
				migrations := c.TempDir()

				generated := runPtahIn(c, "migrations", "generate", "--db-url", database, "--migrations-dir", migrations, "--name", "secondary",
					"--schema-file", writeSecondarySchema(c, "schema.sql", migration.after))
				c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
				up := runPtahIn(c, "migrations", "up", "--db-url", database, "--migrations-dir", migrations)
				c.Assert(up.ExitCode, qt.Equals, 0, historyComment(up))
				engine, column := scratch.secondaryEngineOf(c, name)
				c.Assert(engine, qt.Equals, migration.wantEngine)
				c.Assert(column, qt.Equals, migration.wantColumn)

				down := runPtahIn(c, "migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm")

				c.Assert(down.ExitCode, qt.Equals, 0, historyComment(down))
				engine, column = scratch.secondaryEngineOf(c, name)
				c.Assert(engine, qt.Equals, migration.heldEngine)
				c.Assert(column, qt.Equals, migration.heldColumn)
			})
		}
	}
}

// TestSchemaApplyReadsThePrintOfAPartitionedMySQLSecondaryTableE2E declares a
// partitioned table with the text SHOW CREATE TABLE prints, which has the
// partitioning in a version guard behind the secondary engine. The plan is
// empty on the database it came from, and an empty database gets both.
func TestSchemaApplyReadsThePrintOfAPartitionedMySQLSecondaryTableE2E(t *testing.T) {
	for _, server := range secondaryEngineServers {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, server.server)
			name, database := scratch.database(c, "secondary")
			copied, copyURL := scratch.database(c, "secondary_copy")
			_, err := scratch.admin.ExecContext(c.Context(), "CREATE TABLE "+name+".orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20) NOT SECONDARY) "+
				"SECONDARY_ENGINE = RAPID PARTITION BY HASH (id) PARTITIONS 4")
			c.Assert(err, qt.IsNil)
			var table, printed string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SHOW CREATE TABLE "+name+".orders").Scan(&table, &printed), qt.IsNil)
			c.Assert(printed, qt.Matches, "(?s).* SECONDARY_ENGINE=RAPID\n/\\*!50100 PARTITION BY HASH .*")
			declared := writeSecondarySchema(c, "printed.sql", printed+";\n")

			planned := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", declared, "--dry-run")
			applied := runPtahIn(c, "schema", "apply", "--db-url", copyURL, "--schema-file", declared, "--auto-approve")

			c.Assert(planned.ExitCode, qt.Equals, 0, historyComment(planned))
			c.Assert(planned.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(planned))
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			var reprinted string
			c.Assert(scratch.admin.QueryRowContext(c.Context(), "SHOW CREATE TABLE "+copied+".orders").Scan(&table, &reprinted), qt.IsNil)
			c.Assert(reprinted, qt.Equals, printed)
		})
	}
}

// TestSchemaApplyRefusesASecondaryEngineOnMariaDBE2E holds both clauses
// refused on MariaDB, whose server answers ERROR 1064 and 1911 to them, before
// any statement runs.
func TestSchemaApplyRefusesASecondaryEngineOnMariaDBE2E(t *testing.T) {
	for _, test := range []struct{ name, content, wantErr string }{
		{"the table option", "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY) SECONDARY_ENGINE = RAPID;\n", "unsupported table option: SECONDARY_ENGINE"},
		{"the column attribute", "CREATE TABLE orders (id BIGINT NOT NULL PRIMARY KEY, note VARCHAR(20) NOT SECONDARY);\n", "got 'SECONDARY'"},
	} {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, dbtarget.MariaDBAdmin)
			_, database := scratch.database(c, "secondary")

			applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", writeSecondarySchema(c, "schema.sql", test.content), "--auto-approve")

			c.Assert(applied.ExitCode, qt.Not(qt.Equals), 0, historyComment(applied))
			c.Assert(applied.Stderr, qt.Contains, test.wantErr, historyComment(applied))
		})
	}
}
