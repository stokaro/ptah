//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
)

const (
	// sqlServerPriceTable is a system-versioned table, which a read refuses.
	sqlServerPriceTable = "CREATE TABLE dbo.price (id int NOT NULL PRIMARY KEY, vf datetime2 GENERATED ALWAYS AS ROW START NOT NULL, " +
		"vt datetime2 GENERATED ALWAYS AS ROW END NOT NULL, PERIOD FOR SYSTEM_TIME (vf, vt)) WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = dbo.price_history))"
	// sqlServerTablesBesidePtahs names the tables of a database but Ptah's own.
	sqlServerTablesBesidePtahs = "SELECT name FROM sys.tables WHERE name NOT LIKE N'schema[_]migration%' ORDER BY name"
)

// sqlServerMigrationFiles writes a migration directory, one file per entry.
func sqlServerMigrationFiles(c *qt.C, files map[string]string) string {
	c.Helper()
	dir := filepath.Join(c.TempDir(), "migrations")
	c.Assert(os.MkdirAll(dir, 0o750), qt.IsNil)
	for name, text := range files {
		c.Assert(os.WriteFile(filepath.Join(dir, name), []byte(text), 0o600), qt.IsNil)
	}
	return dir
}

// TestSQLServerExcludesTheTableOfARefusedTriggerE2E leaves a disabled trigger out
// of a run by its table, by its own name, and by keeping another table. Each
// form works for the database whose schema file declares that other table.
func TestSQLServerExcludesTheTableOfARefusedTriggerE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY)", "CREATE TABLE dbo.other (id int NOT NULL PRIMARY KEY)",
		"CREATE TRIGGER dbo.tr ON dbo.t AFTER INSERT AS SELECT 1", "DISABLE TRIGGER dbo.tr ON dbo.t")
	other := sqlServerSchemaFile(c, "CREATE TABLE dbo.other (id int NOT NULL PRIMARY KEY);\n")
	both := sqlServerSchemaFile(c, "CREATE TABLE dbo.other (id int NOT NULL PRIMARY KEY);\nCREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY);\n")

	refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", both, "--dry-run")
	c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, "leave it out of the run with --exclude 't.tr'")
	for _, row := range []struct{ file, flag, selector string }{
		{file: other, flag: "--exclude", selector: "t"},
		{file: other, flag: "--exclude", selector: "dbo.t"},
		{file: both, flag: "--exclude", selector: "t.tr"},
		{file: other, flag: "--include", selector: "other"},
	} {
		applied := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", row.file, "--dry-run", row.flag, row.selector)
		c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
		c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
	}
	inspected := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "inspect", "--url", database, "--exclude", "t")
	c.Assert(inspected.ExitCode, qt.Equals, 0, historyComment(inspected))
	c.Assert(inspected.Stdout, qt.Contains, `table "other"`)
}

// sqlServerPriceHistory is a migration directory that creates a system-versioned
// table and then an ordinary one.
func sqlServerPriceHistory(c *qt.C) string {
	c.Helper()
	return sqlServerMigrationFiles(c, map[string]string{
		"0000000001_price.up.sql": sqlServerPriceTable + ";\n", "0000000001_price.down.sql": "SELECT 1;\n",
		"0000000002_w.up.sql": "CREATE TABLE dbo.w (id int);\n", "0000000002_w.down.sql": "DROP TABLE dbo.w;\n",
	})
}

// TestSQLServerVerifiesBesideASystemVersionedTableE2E adopts a database that holds
// a system-versioned table, and rolls one back to a version that holds it too.
// Both compare the full period and leave the history table attached.
func TestSQLServerVerifiesBesideASystemVersionedTableE2E(t *testing.T) {
	c := qt.New(t)
	migrations := sqlServerPriceHistory(c)
	adopted := sqlServerTableOf(c, sqlServerPriceTable, "CREATE TABLE dbo.w (id int)")
	database := sqlServerTableOf(c)
	sqlServerMigrationsUp(c, database, migrations)

	baselined := runPtahIn(c, "migrations", "baseline", "--db-url", adopted, "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--version", "2")
	rolledBack := runPtahIn(c, "migrations", "down", "--plan", "--db-url", database, "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--target", "1", "--confirm")

	c.Assert(baselined.ExitCode, qt.Equals, 0, historyComment(baselined))
	c.Assert(baselined.Stderr, qt.Not(qt.Contains), `system versioning "price" in the database`)
	c.Assert(rolledBack.ExitCode, qt.Equals, 0, historyComment(rolledBack))
	c.Assert(rolledBack.Stderr, qt.Not(qt.Contains), `system versioning "dbo.price"`)
	c.Assert(sqlServerColumnTexts(c, database, "SELECT OBJECT_NAME(history_table_id) FROM sys.tables WHERE object_id = OBJECT_ID(N'dbo.price') AND temporal_type=2"), qt.DeepEquals, []string{"price_history"})
	c.Assert(sqlServerColumnTexts(c, database, sqlServerTablesBesidePtahs), qt.DeepEquals, []string{"price", "price_history"})
}

// TestSQLServerBaselinesAgainstEntitiesBesideADisabledTriggerE2E adopts a database
// by its Go entities, which declare the trigger. The verification names the
// status it did not compare.
func TestSQLServerBaselinesAgainstEntitiesBesideADisabledTriggerE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL)", "CREATE TRIGGER dbo.tr ON dbo.t AFTER INSERT AS SELECT 1", "DISABLE TRIGGER dbo.tr ON dbo.t")
	migrations := sqlServerMigrationFiles(c, map[string]string{"0000000001_t.up.sql": "CREATE TABLE dbo.t (id int NOT NULL);\n", "0000000001_t.down.sql": "DROP TABLE dbo.t;\n"})
	models := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(models, "m.go"), []byte("package m\n\n//ptah:schema:table name=\"t\"\n"+
		"//ptah:schema:trigger name=\"tr\" table=\"t\" timing=\"AFTER\" event=\"INSERT\" for=\"STATEMENT\" body=\"SELECT 1\"\ntype T struct {\n"+
		"\t//ptah:schema:field name=\"id\" type=\"INT\" not_null=\"true\"\n\tID int\n}\n"), 0o600), qt.IsNil)

	baselined := runPtahIn(c, "migrations", "baseline", "--db-url", database, "--root-dir", models, "--migrations-dir", migrations, "--version", "1")

	c.Assert(baselined.ExitCode, qt.Equals, 0, historyComment(baselined))
	c.Assert(baselined.Stderr, qt.Contains, `t.tr" in the database`)
}

// TestSQLServerRefusesADerivedRollbackOfASystemVersionedTableE2E derives a
// rollback that drops the table. The server refuses the drop with Msg 13552, so
// the plan is refused before its first statement, which would drop dbo.w.
func TestSQLServerRefusesADerivedRollbackOfASystemVersionedTableE2E(t *testing.T) {
	c := qt.New(t)
	migrations := sqlServerPriceHistory(c)
	database := sqlServerTableOf(c)
	sqlServerMigrationsUp(c, database, migrations)

	rolledBack := runPtahIn(c, "migrations", "down", "--plan", "--db-url", database, "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--target", "0", "--confirm")

	c.Assert(rolledBack.ExitCode, qt.Equals, 2, historyComment(rolledBack))
	c.Assert(rolledBack.Stderr, qt.Contains, `cannot drop system-versioned table dbo.price and its history implicitly`)
	c.Assert(sqlServerColumnTexts(c, database, sqlServerTablesBesidePtahs), qt.DeepEquals, []string{"price", "price_history", "w"})
}

// TestSQLServerDescribesBesideASystemVersionedTableE2E checks the period
// and its history table in SQL. Go annotations cannot express the period.
// A checkpoint would need to undo it. Excluding the pair leaves dbo.w.
func TestSQLServerDescribesBesideASystemVersionedTableE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerPriceTable, "CREATE TABLE dbo.w (id int)")
	migrations := sqlServerPriceHistory(c)

	read := []string{"db", "read", "--db-url", database}
	sql := runPtahIn(c, read...)
	c.Assert(sql.ExitCode, qt.Equals, 0, historyComment(sql))
	c.Assert(sql.Stdout, qt.Contains, "[vf] DATETIME2 GENERATED ALWAYS AS ROW START NOT NULL")
	c.Assert(sql.Stdout, qt.Contains, "[vt] DATETIME2 GENERATED ALWAYS AS ROW END NOT NULL")
	c.Assert(sql.Stdout, qt.Contains, "PERIOD FOR SYSTEM_TIME ([vf], [vt])")
	c.Assert(sql.Stdout, qt.Contains, "WITH (SYSTEM_VERSIONING = ON (HISTORY_TABLE = [dbo].[price_history]))")
	c.Assert(sql.Stdout, qt.Not(qt.Contains), "CREATE TABLE [price_history]")
	c.Assert(sql.Stdout, qt.Contains, "CREATE TABLE [w]")
	rest := runPtahIn(c, append(read, "--exclude", "dbo.price", "--exclude", "dbo.price_history")...)
	c.Assert(rest.ExitCode, qt.Equals, 0, historyComment(rest))
	c.Assert(rest.Stdout, qt.Contains, "CREATE TABLE [w]")
	c.Assert(rest.Stdout, qt.Not(qt.Contains), "price")

	for _, row := range []struct {
		args []string
		want string
	}{
		{args: []string{"introspect", "--db-url", database, "--output", "models"}, want: "Go annotations cannot represent PERIOD FOR SYSTEM_TIME on table"},
		{args: []string{"migrations", "checkpoint", "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--dry-run"}, want: "cannot drop system-versioned table"},
	} {
		t.Run(row.args[0], func(t *testing.T) {
			c := qt.New(t)
			args := row.args
			refused := runPtahIn(c, args...)
			c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
			c.Assert(refused.Stderr, qt.Contains, row.want)

			described := runPtahIn(c, append(args, "--exclude", "dbo.price", "--exclude", "dbo.price_history")...)
			c.Assert(described.ExitCode, qt.Equals, 0, historyComment(described))
			c.Assert(described.Stdout, qt.Not(qt.Contains), "price")
		})
	}
}

// TestSQLServerNamesNoFlagACommandLacksE2E runs the commands that have no
// --exclude. The migrate diff command can exclude a pair in its project.
// A checkpoint has no exclusion flag and must refuse an unsafe rollback.
func TestSQLServerNamesNoFlagACommandLacksE2E(t *testing.T) {
	c := qt.New(t)
	atlas := sqlServerMigrationFiles(c, map[string]string{"20260101000000_price.sql": sqlServerPriceTable + ";\n"})
	dir := "file://" + filepath.ToSlash(atlas)
	hashed := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "hash", "--dir", dir)
	c.Assert(hashed.ExitCode, qt.Equals, 0, historyComment(hashed))
	schema := sqlServerSchemaFile(c, "CREATE TABLE dbo.w (id int);\n")
	project := filepath.Join(c.TempDir(), "atlas.hcl")
	c.Assert(os.WriteFile(project, []byte("env \"e\" {\n  exclude = [\"dbo.price\", \"dbo.price_history\"]\n}\n"), 0o600), qt.IsNil)
	diff := []string{"migrate", "diff", "w", "--dir", dir, "--dev-url", sqlServerTableOf(c), "--to", "file://" + filepath.ToSlash(schema)}

	refused := clirun.Run(c, clirun.Compat, clirun.Options{}, diff...)
	written := clirun.Run(c, clirun.Compat, clirun.Options{}, append(diff, "--config", "file://"+filepath.ToSlash(project), "--env", "e")...)
	checkpoint := clirun.Run(c, clirun.Compat, clirun.Options{}, "migrate", "checkpoint", "--dir", dir, "--dev-url", sqlServerTableOf(c))

	c.Assert(refused.ExitCode, qt.Equals, 1, historyComment(refused))
	c.Assert(refused.Stderr, qt.Contains, `cannot drop system-versioned table dbo.price and its history implicitly`)
	c.Assert(refused.Stderr, qt.Not(qt.Contains), "--exclude")
	c.Assert(written.ExitCode, qt.Equals, 0, historyComment(written))
	c.Assert(checkpoint.ExitCode, qt.Equals, 1, historyComment(checkpoint))
	c.Assert(checkpoint.Stderr, qt.Contains, `cannot drop system-versioned table`)
	c.Assert(checkpoint.Stderr, qt.Not(qt.Contains), "exclude")
}

// sqlServerIndexedTable has columns for columnstore, XML and spatial indexes.
const sqlServerIndexedTable = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, a int, b nvarchar(10), x xml, g geometry)"

// TestSQLServerCheckpointWritesSpecialIndexesE2E checks the concrete index
// kind in the checkpoint and the matching drop in its rollback.
func TestSQLServerCheckpointWritesSpecialIndexesE2E(t *testing.T) {
	for _, row := range []struct{ name, sql, want, drop string }{
		{name: "columnstore", sql: "CREATE NONCLUSTERED COLUMNSTORE INDEX ix_cs ON dbo.t (id, a)", want: "CREATE NONCLUSTERED COLUMNSTORE INDEX [ix_cs] ON [t] ([id], [a])", drop: "DROP INDEX [ix_cs] ON [t]"},
		{name: "XML index", sql: "CREATE PRIMARY XML INDEX ix_x ON dbo.t (x)", want: "CREATE PRIMARY XML INDEX [ix_x] ON [t] ([x])", drop: "DROP INDEX [ix_x] ON [t]"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			migrations := sqlServerMigrationFiles(c, map[string]string{"0000000001_a.up.sql": sqlServerIndexedTable + ";\n" + row.sql + ";\n", "0000000001_a.down.sql": "SELECT 1;\n"})
			made := runPtahIn(c, "migrations", "checkpoint", "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--dry-run")
			c.Assert(made.ExitCode, qt.Equals, 0, historyComment(made))
			c.Assert(made.Stdout, qt.Contains, row.want)
			c.Assert(made.Stdout, qt.Contains, row.drop)
			c.Assert(made.Stderr, qt.Not(qt.Contains), "is left out")
		})
	}
}

// TestSQLServerCheckpointNamesWhatItLeavesOutE2E checks the refusal of a
// sequence past 64 bits and a warning about a view's column names.
func TestSQLServerCheckpointNamesWhatItLeavesOutE2E(t *testing.T) {
	for _, row := range []struct {
		name, sql, want string
		exit            int
	}{
		{name: "wide sequence", sql: "CREATE SEQUENCE dbo.s AS decimal(38,0) START WITH 5;\n", exit: 2,
			want: `sequence "dbo.s" cannot be written, and what is written from this read would lack it; leave it out of the run with --exclude 'dbo.s'`},
		{name: "names of a star", sql: "CREATE TABLE dbo.t (id int, a int);\nGO\nCREATE VIEW dbo.v (n, m) AS SELECT * FROM dbo.t;\nGO\n",
			want: `view column list "v" in the replayed schema is left out`},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			migrations := sqlServerMigrationFiles(c, map[string]string{"0000000001_a.up.sql": row.sql, "0000000001_a.down.sql": "SELECT 1;\n"})

			made := runPtahIn(c, "migrations", "checkpoint", "--shadow-db", sqlServerTableOf(c), "--migrations-dir", migrations, "--dry-run")

			c.Assert(made.ExitCode, qt.Equals, row.exit, historyComment(made))
			c.Assert(made.Stderr, qt.Contains, row.want)
		})
	}
}

// TestSQLServerGenerateNamesWhatItLeavesOutE2E plans a migration beside a
// columnstore index. Both the live and replay plans leave the index in place.
func TestSQLServerGenerateNamesWhatItLeavesOutE2E(t *testing.T) {
	c := qt.New(t)
	index := "CREATE NONCLUSTERED COLUMNSTORE INDEX ix_cs ON dbo.t (id, a)"
	database := sqlServerTableOf(c, sqlServerIndexedTable, index)
	history := sqlServerMigrationFiles(c, map[string]string{"0000000001_a.up.sql": sqlServerIndexedTable + ";\n" + index + ";\n", "0000000001_a.down.sql": "SELECT 1;\n"})
	file := sqlServerSchemaFile(c, sqlServerIndexedTable+";\nCREATE TABLE dbo.w (id int);\n")
	for _, source := range [][]string{
		{"--db-url", database, "--migrations-dir", filepath.Join(c.TempDir(), "new")},
		{"--replay", "--dev-url", sqlServerTableOf(c), "--migrations-dir", history},
	} {
		generated := runPtahIn(c, append([]string{"migrations", "generate", "--schema-file", file, "--name", "w"}, source...)...)

		c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
		c.Assert(generated.Stderr, qt.Not(qt.Contains), `nonclustered columnstore index "dbo.t.ix_cs"`)
		written, err := filepath.Glob(filepath.Join(source[len(source)-1], "*_w.up.sql"))
		c.Assert(err, qt.IsNil)
		c.Assert(written, qt.HasLen, 1, historyComment(generated))
		up, err := os.ReadFile(written[0])
		c.Assert(err, qt.IsNil)
		c.Assert(string(up), qt.Contains, "[w]")
		c.Assert(string(up), qt.Not(qt.Contains), "ix_cs")
	}
}

// TestSQLServerRefusesAColumnChangeUnderAnotherIndexE2E changes a column an index
// of each other kind reads. The server refuses the ALTER COLUMN with Msg 5074, so
// the plan is refused by the name of the index. A longer nvarchar is no such change.
func TestSQLServerRefusesAColumnChangeUnderAnotherIndexE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, sqlServerIndexedTable, "CREATE NONCLUSTERED COLUMNSTORE INDEX ix_cs ON dbo.t (id, a, b)",
		"CREATE PRIMARY XML INDEX ix_x ON dbo.t (x)", "CREATE SPATIAL INDEX ix_g ON dbo.t (g) WITH (BOUNDING_BOX = (0, 0, 10, 10))")
	for _, row := range []struct{ from, to, index string }{
		{from: "a int", to: "a bigint", index: "ix_cs"},
		{from: "x xml", to: "x nvarchar(max)", index: "ix_x"},
		{from: "g geometry", to: "g geography", index: "ix_g"},
	} {
		file := sqlServerSchemaFile(c, strings.Replace(sqlServerIndexedTable, row.from, row.to, 1)+";\n")
		refused := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", file, "--auto-approve")
		c.Assert(refused.ExitCode, qt.Equals, 2, historyComment(refused))
		c.Assert(refused.Stderr, qt.Contains, `cannot change while index "`+row.index+`" depends on it`)
	}

	widened := runPtahIn(c, "schema", "apply", "--db-url", database, "--auto-approve",
		"--schema-file", sqlServerSchemaFile(c, strings.Replace(sqlServerIndexedTable, "nvarchar(10)", "nvarchar(20)", 1)+";\n"))

	c.Assert(widened.ExitCode, qt.Equals, 0, historyComment(widened))
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(max_length, '') FROM sys.columns WHERE object_id = OBJECT_ID(N'dbo.t') AND name = N'b'"), qt.DeepEquals, []string{"40"})
}

// TestSQLServerRollsBackAColumnBesideItsReadersE2E rolls back a column with the
// views and functions the same migration added over it. SQL Server refuses to drop
// the column while one created WITH SCHEMABINDING reads it, with Msg 5074.
func TestSQLServerRollsBackAColumnBesideItsReadersE2E(t *testing.T) {
	const held = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY);\n"
	const table = "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int);\nGO\n"
	const function = "CREATE FUNCTION dbo.g (@a int) RETURNS int WITH SCHEMABINDING AS BEGIN RETURN @a + 1 END\nGO\n"
	const reader = "CREATE FUNCTION dbo.r (@a int) RETURNS int WITH SCHEMABINDING AS BEGIN RETURN (SELECT COUNT(n) FROM dbo.t WHERE id = @a) END\nGO\n"
	for _, row := range []struct{ name, desired string }{
		{name: "a view", desired: table + "CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n FROM dbo.t;\nGO\n"},
		{name: "a function", desired: table + "CREATE FUNCTION dbo.f (@a int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT id, n FROM dbo.t WHERE id = @a;\nGO\n"},
		{name: "a chain", desired: table + "CREATE VIEW dbo.z WITH SCHEMABINDING AS SELECT id, n FROM dbo.t;\nGO\n" +
			"CREATE FUNCTION dbo.f (@a int) RETURNS TABLE WITH SCHEMABINDING AS RETURN SELECT id, n FROM dbo.z WHERE id = @a;\nGO\n" +
			"CREATE VIEW dbo.a WITH SCHEMABINDING AS SELECT id, n FROM dbo.f(1);\nGO\n"},
		{name: "a function that reads one column and is called by another", desired: "CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int, " +
			"m int CHECK (dbo.r(m) >= 0));\nGO\n" + reader},
		{name: "a function the column calls", desired: function +
			"CREATE TABLE dbo.t (id int NOT NULL PRIMARY KEY, n int CHECK (dbo.g(n) > 0), m int DEFAULT dbo.g(1), c AS (dbo.g(n)) PERSISTED);\nGO\n" +
			"CREATE VIEW dbo.v WITH SCHEMABINDING AS SELECT id, n, dbo.g(n) AS q FROM dbo.t;\nGO\n"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			database := sqlServerTableOf(c, held, "INSERT INTO dbo.t (id) VALUES (1), (2)")
			migrations := filepath.Join(c.TempDir(), "migrations")
			generated := runPtahIn(c, "migrations", "generate", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, row.desired), "--migrations-dir", migrations, "--name", "n")
			c.Assert(generated.ExitCode, qt.Equals, 0, historyComment(generated))
			sqlServerMigrationsUp(c, database, migrations)

			rolledBack := runPtahIn(c, "migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm")

			c.Assert(rolledBack.ExitCode, qt.Equals, 0, historyComment(rolledBack))
			again := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", sqlServerSchemaFile(c, held), "--dry-run")
			c.Assert(again.Stdout, qt.Contains, "Schema is synced", historyComment(again))
			c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(id, '') FROM dbo.t ORDER BY id"), qt.DeepEquals, []string{"1", "2"})
		})
	}
}

// TestSQLServerReversesASequenceE2E turns a sequence around. One apply moves the
// counter to the declared start, so no value behind it is issued a second time.
func TestSQLServerReversesASequenceE2E(t *testing.T) {
	c := qt.New(t)
	database := sqlServerTableOf(c, "CREATE SEQUENCE dbo.s AS int START WITH 100 INCREMENT BY 1",
		"DECLARE @i int = 0; WHILE @i < 50 BEGIN DECLARE @v int = NEXT VALUE FOR dbo.s; SET @i += 1 END")
	apply := []string{"schema", "apply", "--db-url", database, "--auto-approve",
		"--schema-file", sqlServerSchemaFile(c, "CREATE SEQUENCE dbo.s AS int START WITH 120 INCREMENT BY -1;\n")}

	reversed := runPtahIn(c, apply...)

	c.Assert(reversed.ExitCode, qt.Equals, 0, historyComment(reversed))
	c.Assert(sqlServerColumnTexts(c, database, "SELECT CONCAT(NEXT VALUE FOR dbo.s, '')"), qt.DeepEquals, []string{"120"})
	c.Assert(runPtahIn(c, apply...).Stdout, qt.Contains, "Schema is synced")
}

// TestSQLServerCheckOptionInTheDeclaredQueryE2E declares a view whose query ends in
// WITH CHECK OPTION, as `schema inspect` of an earlier version writes it in HCL and
// as an annotation can. The read holds the option apart from the query, and the two
// are one view on both programs.
func TestSQLServerCheckOptionInTheDeclaredQueryE2E(t *testing.T) {
	c := qt.New(t)
	const query = "SELECT id FROM dbo.t WHERE id > 3 WITH CHECK OPTION"
	database := sqlServerTableOf(c, "CREATE TABLE dbo.t (id int NOT NULL)", "CREATE VIEW dbo.v AS "+query)
	hcl := filepath.Join(c.TempDir(), "schema.hcl")
	c.Assert(os.WriteFile(hcl, []byte("schema \"dbo\" {}\ntable \"t\" {\n  schema = schema.dbo\n  column \"id\" {\n    type = int\n  }\n}\n"+
		"view \"v\" {\n  schema = schema.dbo\n  as = \""+query+"\"\n}\n"), 0o600), qt.IsNil)
	models := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(models, "m.go"), []byte("package m\n\n//ptah:schema:table name=\"t\"\ntype T struct {\n"+
		"\t//ptah:schema:field name=\"id\" type=\"INT\" not_null=\"true\"\n\tID int\n}\n\n//ptah:schema:view name=\"v\" body=\""+query+"\"\ntype V struct{}\n"), 0o600), qt.IsNil)

	for _, source := range [][]string{{"--schema-file", hcl}, {"--root-dir", models}} {
		for range 2 {
			applied := runPtahIn(c, append([]string{"schema", "apply", "--db-url", database, "--auto-approve"}, source...)...)
			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(applied.Stdout, qt.Contains, "Schema is synced")
		}
		drift := runPtahIn(c, append([]string{"schema", "drift", "--db-url", database}, source...)...)
		c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
	}
	compat := clirun.Run(c, clirun.Compat, clirun.Options{}, "schema", "apply", "--url", database, "--to", "file://"+filepath.ToSlash(hcl),
		"--dev-url", sqlServerTableOf(c), "--auto-approve")
	c.Assert(compat.ExitCode, qt.Equals, 0, historyComment(compat))
	c.Assert(compat.Stdout, qt.Contains, "Schema is synced")
}
