//go:build integration

package migrateup_test

import (
	"context"
	"fmt"
	"path/filepath"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// keeping is a migration that names what a removal names and takes nothing away
// that was there before it. In its SQL, {table} is the name of the table that
// setup creates with two rows.
type keeping struct {
	name      string
	setup     []string
	up        string
	args      []string
	leftovers []string
}

// runsUnasked runs a migration without --allow-destructive. The server runs it,
// and the two rows of the table are there behind it.
func runsUnasked(c *qt.C, url string, row keeping) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), url)
	c.Assert(err, qt.IsNil)
	table := fmt.Sprintf("keeping_%d", time.Now().UnixNano())
	named := func(sql string) string { return strings.ReplaceAll(sql, "{table}", table) }
	c.Cleanup(func() {
		// The test's context is canceled before its cleanups run.
		for _, statement := range append(row.leftovers, "DROP TABLE {table}", "DROP TABLE {table}_rev", "DROP TABLE {table}_rev_log") {
			_, _ = conn.ExecContext(context.Background(), named(statement))
		}
		dbschema.CloseAndWarn(conn)
	})
	for _, statement := range row.setup {
		_, err := conn.ExecContext(c.Context(), named(statement))
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	dir := c.TempDir()
	writeLintGateMigration(c, dir, "0000000001_step.up.sql", named(row.up))
	writeLintGateMigration(c, dir, "0000000001_step.down.sql", "SELECT 1;\n")

	ran := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()},
		append([]string{"migrations", "up", "--db-url", url, "--migrations-dir", dir, "--migrations-table", table + "_rev"}, row.args...)...)

	c.Assert(ran.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", ran.Stdout, ran.Stderr))
	var rows int
	c.Assert(conn.QueryRowContext(c.Context(), named(countRows)).Scan(&rows), qt.IsNil)
	c.Assert(rows, qt.Equals, 2)
}

// TestMigrateUp_RunsWhatTakesNothingAway holds the forms the engines take and
// the gate has to let through: an object that stores nothing dropped and made
// again, a table of the file's own, and the words of a removal where no removal
// runs.
func TestMigrateUp_RunsWhatTakesNothingAway(t *testing.T) {
	clickhouse := []string{"CREATE TABLE {table} (id Int32, note String) ENGINE = MergeTree ORDER BY id", "INSERT INTO {table} VALUES (1, 'a'), (2, 'b')"}
	for _, engine := range []struct {
		name   string
		engine dbtarget.Engine
		rows   []keeping
	}{
		{name: "PostgreSQL", engine: dbtarget.PostgreSQL, rows: []keeping{
			{name: "views made again", setup: append(filled, "CREATE VIEW {table}_v AS SELECT id FROM {table}", "CREATE VIEW {table}_w AS SELECT id FROM {table}"),
				up:        "DROP VIEW IF EXISTS public.{table}_v, {table}_w;\nCREATE VIEW \"{table}_v\" AS SELECT note FROM {table};\nCREATE VIEW {table}_w AS SELECT note FROM {table};",
				leftovers: []string{"DROP VIEW {table}_v", "DROP VIEW {table}_w"}},
			{name: "a view made again in a DO block", setup: append(filled, "CREATE VIEW {table}_v AS SELECT id FROM {table}"),
				up:        "DO $$ BEGIN DROP VIEW IF EXISTS {table}_v; CREATE VIEW {table}_v AS SELECT note FROM {table}; END $$;",
				leftovers: []string{"DROP VIEW {table}_v"}},
			{name: "a table of the file", setup: filled,
				up: "CREATE TABLE {table}_n AS SELECT * FROM {table};\nDELETE FROM {table}_n x;\nALTER TABLE {table}_n RENAME TO {table}_m;\nTRUNCATE {table}_m;\nDROP TABLE {table}_m;"},
			{name: "a temporary table under the name of the table", setup: filled,
				up: "CREATE TEMP TABLE {table} (id int);\nDELETE FROM {table};\nDROP TABLE pg_temp.{table};"},
			{name: "a column named delete", setup: append(filled, "ALTER TABLE {table} ADD COLUMN \"delete\" boolean"),
				up: "MERGE INTO {table} u USING (SELECT 1 AS id) s ON u.id = s.id WHEN MATCHED THEN UPDATE SET delete = true;"},
			{name: "a rule of two actions", setup: append(filled, "CREATE VIEW {table}_v AS SELECT id FROM {table}"),
				up: "CREATE RULE r AS ON DELETE TO {table}_v DO ALSO (DELETE FROM {table} WHERE id = OLD.id; DELETE FROM {table} WHERE id < 0);\n" +
					"SELECT count(*) FROM {table}_v;",
				leftovers: []string{"DROP VIEW {table}_v"}},
			{name: "a call", setup: append(filled, "CREATE PROCEDURE {table}_p() LANGUAGE sql AS 'SELECT 1'"),
				up: "CALL {table}_p();", leftovers: []string{"DROP PROCEDURE {table}_p"}},
		}},
		{name: "MySQL", engine: dbtarget.MySQL, rows: []keeping{
			{name: "a procedure made again", setup: append(filled, "CREATE PROCEDURE {table}_p() SELECT 1"),
				up: "DROP PROCEDURE IF EXISTS {table}_p;\nCREATE PROCEDURE {table}_p() SELECT 2;\nCALL {table}_p();", args: []string{"--tx-mode", "none"},
				leftovers: []string{"DROP PROCEDURE {table}_p"}},
			{name: "an alias of a table of the file", setup: filled, up: "CREATE TABLE {table}_n (id INT);\nDELETE x FROM {table}_n x;\nDROP TABLE {table}_n;"},
		}},
		{name: "MariaDB", engine: dbtarget.MariaDB, rows: []keeping{
			{name: "a block outside a routine", setup: filled,
				up: "BEGIN NOT ATOMIC\nDECLARE n INT DEFAULT 0;\nWHILE n < 2 DO SET n = n + 1; END WHILE;\nSELECT 'DROP TABLE {table}', n;\nEND;"},
		}},
		{name: "ClickHouse", engine: dbtarget.ClickHouse, rows: []keeping{
			{name: "a materialized view that writes to a table",
				setup:     append(clickhouse, "CREATE TABLE {table}_t (id Int32) ENGINE = MergeTree ORDER BY id", "CREATE MATERIALIZED VIEW {table}_mv TO {table}_t AS SELECT id FROM {table}"),
				up:        "DROP VIEW {table}_mv;\nCREATE MATERIALIZED VIEW {table}_mv TO {table}_t AS SELECT id FROM {table} WHERE id > 1;",
				leftovers: []string{"DROP VIEW {table}_mv", "DROP TABLE {table}_t"}},
			{name: "an index named in parentheses", setup: append(clickhouse, "ALTER TABLE {table} ADD INDEX i id TYPE minmax"),
				up: "ALTER TABLE {table} (DROP INDEX i);"},
		}},
		{name: "SQL Server", engine: dbtarget.SQLServer, rows: []keeping{
			{name: "a synonym made again", setup: append(filled, "CREATE SYNONYM {table}_s FOR dbo.{table}"),
				up:        "DROP SYNONYM IF EXISTS [dbo].[{table}_s];\nGO\nCREATE SYNONYM {table}_s FOR [dbo].[{table}];",
				leftovers: []string{"DROP SYNONYM {table}_s"}},
			{name: "tables the server drops itself", setup: filled,
				up: "DECLARE @t TABLE(id INT);\nINSERT INTO @t SELECT id FROM {table};\nDELETE x FROM @t x;\nSELECT id INTO #t FROM {table};\nDELETE FROM #t;\nDROP TABLE #t;"},
		}},
		{name: "Oracle", engine: dbtarget.Oracle, rows: []keeping{
			{name: "an anonymous block", setup: []string{"CREATE TABLE {table} (id NUMBER)", "INSERT INTO {table} VALUES (1)"},
				up: "BEGIN\nEXECUTE IMMEDIATE 'INSERT INTO {table} VALUES (2)';\nDELETE FROM {table} WHERE id > 2;\nEND;\n/"},
		}},
	} {
		t.Run(engine.name, func(t *testing.T) {
			url := dbtarget.URL(t, engine.engine)
			for _, row := range engine.rows {
				t.Run(row.name, func(t *testing.T) {
					runsUnasked(qt.New(t), url, row)
				})
			}
		})
	}
	t.Run("SQLite", func(t *testing.T) {
		c := qt.New(t)
		runsUnasked(c, atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "app.db")), keeping{
			setup: append(filled, "CREATE VIEW {table}_v AS SELECT id FROM {table}"),
			up: "DROP VIEW main.{table}_v;\nCREATE VIEW {table}_v AS SELECT note FROM {table};\n" +
				"CREATE TEMP TABLE {table}_t (id INT);\nDELETE FROM {table}_t;\nDROP TABLE temp.{table}_t;",
		})
	})
}
