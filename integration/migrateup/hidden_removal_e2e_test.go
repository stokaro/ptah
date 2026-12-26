//go:build integration

package migrateup_test

import (
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/atlasurl"
	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// removal is a migration that takes data away in a form that does not spell a
// plain DROP TABLE at the start of a statement. In its SQL, {table} is the name
// of the table the migration touches.
type removal struct {
	name string
	// setup creates the table and fills it.
	setup []string
	// first are the migrations the run applies in front of up.
	first []string
	// up is the migration, and args are further arguments of the run.
	up   string
	args []string
	// finding is the line and the rule the refusal names.
	finding string
	// held counts what the migration removes, and before is that count while
	// nothing is removed. A migration that ran leaves zero.
	held   string
	before int
	// leftovers are the statements that remove what else the row creates.
	leftovers []string
}

// refuseThenAllow runs a removal without --allow-destructive, which changes
// nothing, and with it, which removes what the row says. The second run shows
// that the server does run the statement the first run refused.
func refuseThenAllow(c *qt.C, dbURL string, row removal) {
	c.Helper()
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	table := fmt.Sprintf("removal_%d", time.Now().UnixNano())
	revisions := table + "_rev"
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
	held := func() int {
		var count int
		c.Assert(conn.QueryRowContext(c.Context(), named(row.held)).Scan(&count), qt.IsNil)
		return count
	}
	c.Assert(held(), qt.Equals, row.before)
	dir := c.TempDir()
	for before, up := range append(slices.Clone(row.first), row.up) {
		writeLintGateMigration(c, dir, fmt.Sprintf("%010d_step.up.sql", before+1), named(up))
		writeLintGateMigration(c, dir, fmt.Sprintf("%010d_step.down.sql", before+1), "SELECT 1;\n")
	}
	args := append([]string{"migrations", "up", "--db-url", dbURL, "--migrations-dir", dir, "--migrations-table", revisions}, row.args...)

	refused := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, args...)

	c.Assert(refused.ExitCode, qt.Equals, 2, qt.Commentf("stdout:\n%s\nstderr:\n%s", refused.Stdout, refused.Stderr))
	c.Assert(refused.Stderr, qt.Contains, "pending migrations contain destructive statements")
	c.Assert(refused.Stderr, qt.Contains, fmt.Sprintf("%010d_step.up.sql:%s error: ", len(row.first)+1, row.finding))
	c.Assert(held(), qt.Equals, row.before)

	allowed := clirun.Run(c, clirun.Ptah, clirun.Options{Dir: c.TempDir()}, append(args, "--allow-destructive")...)

	c.Assert(allowed.ExitCode, qt.Equals, 0, qt.Commentf("stdout:\n%s\nstderr:\n%s", allowed.Stdout, allowed.Stderr))
	c.Assert(held(), qt.Equals, 0)
}

// withQuery is dbURL with one more parameter. The address may name its host as
// tcp(host:port), which url.Parse refuses, so only the query is parsed.
func withQuery(c *qt.C, dbURL, name, value string) string {
	c.Helper()
	address, rawQuery, _ := strings.Cut(dbURL, "?")
	query, err := url.ParseQuery(rawQuery)
	c.Assert(err, qt.IsNil)
	query.Set(name, value)
	return address + "?" + query.Encode()
}

// filled creates the table with two rows, in SQL every engine here but
// ClickHouse and Oracle takes.
var filled = []string{"CREATE TABLE {table} (id INT, note VARCHAR(20))", "INSERT INTO {table} VALUES (1, 'a'), (2, 'b')"}

const (
	countRows = "SELECT count(*) FROM {table}"
	// countTables counts the table where information_schema lists it.
	countTables = "SELECT count(*) FROM information_schema.tables WHERE table_name = '{table}'"
	// countNotes counts the note column of the table.
	countNotes = "SELECT count(*) FROM information_schema.columns WHERE table_name = '{table}' AND column_name = 'note'"
)

// TestMigrateUp_RefusesARemovalOnPostgreSQL covers the forms PostgreSQL runs: a
// DO block, whose body is a string to the server's own parser, a statement
// after a parameter named begin, and a statement a carriage return hides at the
// end of a comment.
func TestMigrateUp_RefusesARemovalOnPostgreSQL(t *testing.T) {
	for _, row := range []removal{
		{name: "a branch of a DO block", setup: filled, held: countTables, before: 1, finding: "3 destructive/drop-table",
			up: "DO $$ BEGIN\nIF EXISTS (SELECT 1 FROM {table}) THEN\nDROP TABLE {table};\nEND IF; END $$"},
		{name: "text a DO block builds", setup: filled, held: countTables, before: 1, finding: "2 destructive/drop-table",
			up: "DO $$ BEGIN\nEXECUTE format('DROP TABLE %I', '{table}'); END $$;"},
		{name: "a DELETE with no WHERE", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "DELETE FROM {table};"},
		{name: "after a parameter named begin", setup: filled, held: countTables, before: 1, finding: "2 destructive/drop-table",
			up:        "CREATE FUNCTION {table}_f(begin int) RETURNS int LANGUAGE sql AS 'SELECT 1';\nDROP TABLE {table};",
			leftovers: []string{"DROP FUNCTION {table}_f"}},
		{name: "after a comment a carriage return ends", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "-- note\rDROP TABLE {table};"},
		{name: "a DO block with an option of its compiler", setup: filled, held: countTables, before: 1, finding: "2 destructive/drop-table",
			up: "DO $$ #variable_conflict use_column\nBEGIN DROP TABLE {table}; END $$;"},
		{name: "a DELETE that EXPLAIN runs", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "EXPLAIN ANALYZE DELETE FROM {table};"},
		{name: "a DELETE whose rows COPY writes", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "COPY (DELETE FROM {table} RETURNING *) TO '/dev/null';"},
		{name: "a DELETE whose rows a new table keeps", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up:        "CREATE TABLE {table}_kept AS WITH d AS (DELETE FROM {table} RETURNING *) SELECT * FROM d;",
			leftovers: []string{"DROP TABLE {table}_kept"}},
		{name: "a prepared DELETE", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "PREPARE {table}_p AS DELETE FROM {table};\nEXECUTE {table}_p;\nDEALLOCATE {table}_p;"},
		{name: "the rows of an old table that took a new name", setup: filled, before: 1, finding: "4 destructive/drop-table",
			held: "SELECT count(*) FROM information_schema.columns WHERE column_name = 'note' AND table_name LIKE '{table}%'",
			up: "CREATE TABLE {table}_n (id INT);\nALTER TABLE {table} RENAME TO {table}_o; ALTER TABLE {table}_n RENAME TO {table};\n" +
				"ALTER TABLE {table}_o RENAME TO {table}_n;\nDROP TABLE {table}_n;",
			leftovers: []string{"DROP TABLE {table}_n"}},
		{name: "the value of a sequence made again", held: "SELECT last_value - 1 FROM {table}_s", before: 7, finding: "1 destructive/drop-object",
			setup:     []string{"CREATE SEQUENCE {table}_s", "SELECT setval('{table}_s', 8)"},
			up:        "DROP SEQUENCE {table}_s;\nCREATE SEQUENCE {table}_s;",
			leftovers: []string{"DROP SEQUENCE {table}_s"}},
		{name: "the attribute of a type", held: "SELECT count(*) FROM information_schema.attributes WHERE udt_name = '{table}_t' AND attribute_name = 'zip'",
			setup: []string{"CREATE TYPE {table}_t AS (city text, zip text)"}, before: 1, finding: "1 destructive/drop-object",
			up: "ALTER TYPE {table}_t DROP ATTRIBUTE zip;", leftovers: []string{"DROP TYPE {table}_t"}},
		{name: "a table beside one of another schema", held: countRows, before: 2, finding: "2 destructive/truncate-table",
			setup:     append([]string{"CREATE SCHEMA {table}_s"}, filled...),
			up:        "CREATE TABLE {table}_s.{table} (id INT);\nTRUNCATE {table};",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE"}},
		{name: "a table swapped through another schema", held: countRows, before: 2, finding: "4 destructive/drop-table",
			setup: append([]string{"CREATE SCHEMA {table}_s"}, filled...),
			up: "CREATE TABLE {table}_new (LIKE {table});\nALTER TABLE {table} SET SCHEMA {table}_s;\n" +
				"ALTER TABLE {table}_new RENAME TO {table};\nDROP TABLE {table}_s.{table};",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE"}},
		{name: "a function beside one of another schema", before: 1, finding: "1 destructive/drop-object",
			setup:     []string{"CREATE SCHEMA {table}_s", "CREATE FUNCTION {table}_f() RETURNS int LANGUAGE sql AS 'SELECT 1'"},
			held:      "SELECT count(*) FROM pg_proc WHERE proname = '{table}_f' AND pronamespace = 'public'::regnamespace",
			up:        "DROP FUNCTION {table}_f();\nCREATE FUNCTION {table}_s.{table}_f() RETURNS int LANGUAGE sql AS 'SELECT 1';",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE", "DROP FUNCTION {table}_f()"}},
		{name: "a table beside one of an earlier search path", held: countRows, before: 2, finding: "4 destructive/truncate-table",
			setup:     append([]string{"CREATE SCHEMA {table}_s"}, filled...),
			up:        "SET search_path TO {table}_s;\nCREATE TABLE {table} (id INT);\nRESET ALL;\nTRUNCATE {table};",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE"}},
		{name: "a table beside one of a search path a block left", held: countRows, before: 2, finding: "4 destructive/truncate-table",
			setup: append([]string{"CREATE SCHEMA {table}_s"}, filled...),
			up: "SET search_path TO {table}_s;\nCREATE TABLE {table} (id INT);\n" +
				"DO $$ BEGIN PERFORM \"pg_catalog\".\"set_config\"('search_path', 'public', false); END $$;\nTRUNCATE {table};",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE"}},
		{name: "a table beside one of the search path of an earlier file", held: countRows, before: 2, finding: "2 destructive/truncate-table",
			setup: append([]string{"CREATE SCHEMA {table}_s"}, filled...), first: []string{"SET search_path TO {table}_s;"},
			up:        "CREATE TABLE {table} (id INT);\nTRUNCATE public.{table};",
			leftovers: []string{"DROP SCHEMA {table}_s CASCADE"}},
		{name: "a child of a new table", setup: filled, held: countRows, before: 2, finding: "3 destructive/truncate-table",
			up:        "CREATE TABLE {table}_p (id INT, note VARCHAR(20));\nALTER TABLE {table} INHERIT {table}_p;\nTRUNCATE {table}_p;",
			leftovers: []string{"DROP TABLE {table}_p CASCADE"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.PostgreSQL), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalBesideTheSchemaOfTheURL names a schema in the
// search_path of the address, so a table written without a schema is one of that
// schema and not of public.
func TestMigrateUp_RefusesARemovalBesideTheSchemaOfTheURL(t *testing.T) {
	for _, row := range []removal{
		{name: "a table of public", held: "SELECT count(*) FROM public.{table}", before: 2, finding: "3 destructive/truncate-table",
			setup: []string{"CREATE TABLE public.{table} (id INT, note VARCHAR(20))", "INSERT INTO public.{table} VALUES (1, 'a'), (2, 'b')"},
			up: "CREATE TABLE {table} (LIKE public.{table});\nINSERT INTO {table} SELECT * FROM public.{table};\n" +
				"TRUNCATE public.{table};",
			leftovers: []string{"DROP TABLE public.{table}"}},
		{name: "a table of the schema", held: countRows, before: 2, finding: "2 destructive/truncate-table", setup: filled,
			up:        "CREATE TABLE public.{table} (id INT);\nTRUNCATE {table};",
			leftovers: []string{"DROP TABLE public.{table}"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			dbURL := dbtarget.URL(c, dbtarget.PostgreSQL)
			schema := fmt.Sprintf("removal_path_%d", time.Now().UnixNano())
			conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
			c.Assert(err, qt.IsNil)
			_, err = conn.ExecContext(c.Context(), "CREATE SCHEMA "+schema)
			c.Assert(err, qt.IsNil)
			c.Cleanup(func() {
				_, _ = conn.ExecContext(context.Background(), "DROP SCHEMA "+schema+" CASCADE")
				dbschema.CloseAndWarn(conn)
			})

			refuseThenAllow(c, withQuery(c, dbURL, "search_path", schema), row)
		})
	}
}

// besideAnotherDatabase creates a table in another database of a MySQL or
// MariaDB server and empties the one of the same name in the session's. The
// account of the tests may create a database of that name.
var besideAnotherDatabase = removal{
	name: "a table beside one of another database", held: countRows, before: 2, finding: "2 destructive/truncate-table",
	setup: append([]string{"CREATE DATABASE ptah_rt_{table}"}, filled...),
	up:    "CREATE TABLE ptah_rt_{table}.{table} (id INT);\nTRUNCATE TABLE {table};",
	args:  []string{"--tx-mode", "none"}, leftovers: []string{"DROP DATABASE ptah_rt_{table}"},
}

// TestMigrateUp_RefusesARemovalOnMySQL covers the forms of MySQL: the plural
// DROP TABLES, a partition, an operator that looks like a comment, an
// executable comment that closes inside the statement, and a prepared text.
func TestMigrateUp_RefusesARemovalOnMySQL(t *testing.T) {
	for _, row := range []removal{
		{name: "DROP TABLES", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table", up: "DROP TABLES {table};"},
		{name: "after two minus signs", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "UPDATE {table} SET id = id--1; DROP TABLE {table};"},
		{name: "an executable comment", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "/*!50000 DROP */ TABLE {table};", args: []string{"--tx-mode", "none"}},
		{name: "a prepared text", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "PREPARE x FROM 'DROP TABLE {table}';\nEXECUTE x;\nDEALLOCATE PREPARE x;", args: []string{"--tx-mode", "none"}},
		{name: "a partition", held: countRows, before: 2, finding: "1 destructive/drop-partition",
			setup: []string{
				"CREATE TABLE {table} (id INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10), PARTITION p1 VALUES LESS THAN (20))",
				"INSERT INTO {table} VALUES (1), (2)",
			},
			up: "ALTER TABLE {table} DROP PARTITION p0;"},
		{name: "the rows of a partition", held: countRows, before: 2, finding: "1 destructive/drop-partition",
			setup: []string{
				"CREATE TABLE {table} (id INT) PARTITION BY RANGE (id) (PARTITION p0 VALUES LESS THAN (10))",
				"INSERT INTO {table} VALUES (1), (2)",
			},
			up: "ALTER TABLE {table} TRUNCATE PARTITION p0;"},
		besideAnotherDatabase,
		{name: "a table swapped through another database", held: countRows, before: 2, finding: "2 destructive/drop-table",
			setup: append([]string{"CREATE DATABASE ptah_rt_{table}"}, filled...),
			up: "CREATE TABLE {table}_new (id INT, note VARCHAR(20)); RENAME TABLE {table} TO ptah_rt_{table}.{table}, {table}_new TO {table};\n" +
				"DROP TABLE ptah_rt_{table}.{table};",
			args: []string{"--tx-mode", "none"}, leftovers: []string{"DROP DATABASE ptah_rt_{table}"}},
		{name: "a table of a MERGE table", held: countRows, before: 2, finding: "2 destructive/delete-rows",
			setup: []string{"CREATE TABLE {table} (id INT) ENGINE=MyISAM", "INSERT INTO {table} VALUES (1), (2)"},
			up:    "CREATE TABLE {table}_m (id INT) ENGINE=MERGE UNION=({table});\nDELETE FROM {table}_m;",
			args:  []string{"--tx-mode", "none"}, leftovers: []string{"DROP TABLE {table}_m"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.MySQL), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalOfALiteralBackslashSession runs a statement in a
// session with NO_BACKSLASH_ESCAPES, where the string ends at the quote behind
// the backslash and the server drops the column. In another session the same
// text is one open string.
func TestMigrateUp_RefusesARemovalOfALiteralBackslashSession(t *testing.T) {
	c := qt.New(t)
	refuseThenAllow(c, withQuery(c, dbtarget.URL(c, dbtarget.MySQL), "sql_mode", "'NO_BACKSLASH_ESCAPES,STRICT_TRANS_TABLES'"), removal{
		setup: filled, held: countNotes, before: 1, finding: "1 destructive/drop-column",
		up: `ALTER TABLE {table} COMMENT = 'x\', DROP COLUMN note;`, args: []string{"--tx-mode", "none"},
	})
}

// TestMigrateUp_RefusesARemovalOnMariaDB covers the words MariaDB takes between
// ALTER TABLE and what the statement drops, and the forms MySQL has no
// statement for.
func TestMigrateUp_RefusesARemovalOnMariaDB(t *testing.T) {
	for _, row := range []removal{
		{name: "a column after WAIT", setup: filled, held: countNotes, before: 1, finding: "1 destructive/drop-column",
			up: "ALTER TABLE {table} WAIT 5 DROP COLUMN note;"},
		{name: "a column after ONLINE", setup: filled, held: countNotes, before: 1, finding: "1 destructive/drop-column",
			up: "ALTER ONLINE TABLE {table} DROP COLUMN note;"},
		{name: "a text that runs at once", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "EXECUTE IMMEDIATE 'DROP TABLE {table}';", args: []string{"--tx-mode", "none"}},
		{name: "behind the settings of one statement", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "SET STATEMENT max_statement_time=60 FOR DROP TABLE {table};", args: []string{"--tx-mode", "none"}},
		{name: "a DELETE that ANALYZE runs", setup: filled, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "ANALYZE DELETE FROM {table};"},
		{name: "a block outside a routine", setup: filled, held: countRows, before: 2, finding: "3 destructive/delete-rows",
			up: "BEGIN NOT ATOMIC\nDECLARE n INT DEFAULT 0;\nDELETE FROM {table};\nEND;"},
		{name: "a branch outside a routine", setup: filled, held: countTables, before: 1, finding: "2 destructive/drop-table",
			up: "IF (SELECT count(*) FROM {table}) > 0 THEN\nDROP TABLE {table};\nEND IF;", args: []string{"--tx-mode", "none"}},
		{name: "rows that repeat a new key", before: 1, finding: "1 destructive/delete-rows",
			setup: []string{"CREATE TABLE {table} (id INT, note VARCHAR(20))", "INSERT INTO {table} VALUES (1, 'a'), (1, 'b')"},
			held:  "SELECT count(*) - 1 FROM {table}", up: "ALTER IGNORE TABLE {table} ADD UNIQUE KEY one (id);"},
		{name: "the history of a table", before: 1, finding: "1 destructive/drop-system-versioning",
			setup: []string{"CREATE TABLE {table} (id INT) WITH SYSTEM VERSIONING", "INSERT INTO {table} VALUES (1)", "UPDATE {table} SET id = 2"},
			held:  countTables + " AND table_type = 'SYSTEM VERSIONED'",
			up:    "ALTER TABLE {table} DROP SYSTEM VERSIONING;"},
		besideAnotherDatabase,
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.MariaDB), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalOnClickHouse covers the partition, the column
// values and the rows ClickHouse removes through ALTER TABLE.
func TestMigrateUp_RefusesARemovalOnClickHouse(t *testing.T) {
	setup := []string{
		"CREATE TABLE {table} (id Int32, note String) ENGINE = MergeTree PARTITION BY id < 10 ORDER BY id",
		"INSERT INTO {table} VALUES (1, 'a'), (2, 'b')",
	}
	for _, row := range []removal{
		{name: "a partition", setup: setup, held: countRows, before: 2, finding: "1 destructive/drop-partition",
			up: "ALTER TABLE {table} DROP PARTITION 1;"},
		{name: "the values of a column", setup: setup, held: "SELECT count(*) FROM {table} WHERE note != ''", before: 2, finding: "1 destructive/clear-column",
			up: "ALTER TABLE {table} CLEAR COLUMN note SETTINGS mutations_sync = 2;"},
		{name: "every row", setup: setup, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "ALTER TABLE {table} DELETE WHERE 1 SETTINGS mutations_sync = 2;"},
		{name: "a column named in parentheses", setup: setup, before: 1, finding: "1 destructive/drop-column",
			held: "SELECT count(*) FROM system.columns WHERE table = '{table}' AND name = 'note'",
			up:   "ALTER TABLE {table} (DROP COLUMN note);"},
		{name: "a table detached for good", setup: setup, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "DETACH TABLE {table} PERMANENTLY;", leftovers: []string{"ATTACH TABLE {table}"}},
		{name: "a table dropped beside another statement", setup: setup, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up:        "CREATE TABLE {table}_new (id Int8) ENGINE = Log PARALLEL WITH DROP TABLE {table};",
			leftovers: []string{"DROP TABLE {table}_new"}},
		{name: "a table beside one of another database", held: countRows, before: 2, finding: "2 destructive/truncate-table",
			setup:     append([]string{"CREATE DATABASE {table}_other"}, setup...),
			up:        "CREATE TABLE {table}_other.{table} (id Int32) ENGINE = MergeTree ORDER BY id;\nTRUNCATE TABLE {table};",
			leftovers: []string{"DROP DATABASE {table}_other"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.ClickHouse), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalOnSQLServer covers a removal in the text of an
// EXEC, one whose rows an INSERT stores, and a table whose rows another one
// takes.
func TestMigrateUp_RefusesARemovalOnSQLServer(t *testing.T) {
	stored := append([]string{"CREATE TABLE {table}_stored (v INT)"}, filled...)
	leftovers := []string{"DROP TABLE {table}_stored"}
	for _, row := range []removal{
		{name: "the literal whose rows an INSERT stores", setup: stored, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "INSERT INTO {table}_stored (v) EXEC ('DROP TABLE {table}; SELECT 1');", leftovers: leftovers},
		{name: "literals an EXEC joins", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "EXEC('DROP ' + 'TABLE {table}');"},
		{name: "a literal run as another user", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "EXEC('DROP TABLE {table}') AS USER = 'dbo';"},
		{name: "a DELETE whose OUTPUT an INSERT stores", setup: stored, held: countRows, before: 2, finding: "1 destructive/delete-rows",
			up: "INSERT INTO {table}_stored SELECT id FROM (DELETE FROM {table} OUTPUT deleted.id) d;", leftovers: leftovers},
		{name: "a table that a GOTO keeps from being created", setup: filled, held: countTables, before: 1, finding: "1 destructive/drop-table",
			up: "BEGIN IF OBJECT_ID('{table}') IS NOT NULL GOTO wipe; CREATE TABLE {table} (id INT); wipe: DROP TABLE {table}; END;"},
		{name: "a table switched to another", held: countRows, before: 2, finding: "1 destructive/drop-partition",
			setup: append([]string{"CREATE TABLE {table}_stored (id INT, note VARCHAR(20))"}, filled...),
			up:    "ALTER TABLE {table} SWITCH TO {table}_stored;", leftovers: leftovers},
		{name: "a table a SELECT copies to another schema", held: countRows, before: 2, finding: "2 destructive/truncate-table",
			setup:     append([]string{"CREATE SCHEMA {table}_s"}, filled...),
			up:        "SELECT * INTO {table}_s.{table} FROM {table};\nTRUNCATE TABLE {table};",
			leftovers: []string{"DROP TABLE {table}_s.{table}", "DROP SCHEMA {table}_s"}},
		{name: "a table beside one made in the database an EXEC names", setup: filled, held: countRows, before: 2, finding: "2 destructive/truncate-table",
			up:        "EXEC tempdb.sys.sp_executesql N'CREATE TABLE dbo.{table} (id INT)';\nTRUNCATE TABLE dbo.{table};",
			leftovers: []string{"DROP TABLE tempdb.dbo.{table}"}},
		{name: "a table beside one renamed in another database", held: countRows, before: 2, finding: "3 destructive/truncate-table",
			setup: append([]string{"CREATE TABLE tempdb.dbo.{table}_new (id INT)"}, filled...),
			up: "CREATE TABLE dbo.{table}_new (id INT);\nEXEC tempdb.sys.sp_rename 'dbo.{table}_new', '{table}';\n" +
				"TRUNCATE TABLE dbo.{table};",
			leftovers: []string{"DROP TABLE dbo.{table}_new", "DROP TABLE tempdb.dbo.{table}"}},
		{name: "a text that runs with no EXEC", setup: filled, held: countRows, before: 2, finding: "1 destructive/truncate-table",
			up: "sp_executesql N'TRUNCATE TABLE dbo.{table}';"},
		{name: "a text behind @statement", setup: filled, held: countRows, before: 2, finding: "1 destructive/truncate-table",
			up: "EXEC dbo.sp_executesql @statement = N'TRUNCATE TABLE dbo.{table}';"},
		{name: "a text of a quoted procedure", setup: filled, held: countRows, before: 2, finding: "1 destructive/truncate-table",
			up: `EXEC "sp_executesql" N'TRUNCATE TABLE dbo.{table}';`},
		{name: "a table renamed by a procedure behind dots", held: countRows, before: 2, finding: "4 destructive/truncate-table",
			setup: filled,
			up: "CREATE TABLE dbo.{table}_t (id INT);\nEXEC ..sp_rename 'dbo.{table}_t', '{table}_n';\nEXEC ..sp_rename 'dbo.{table}', '{table}_t';\n" +
				"TRUNCATE TABLE dbo.{table}_t;\nEXEC sp_rename 'dbo.{table}_t', '{table}';",
			leftovers: []string{"DROP TABLE dbo.{table}_n"}},
		{name: "a table beside one an EXEC makes in another database", setup: filled, held: countRows, before: 2, finding: "2 destructive/truncate-table",
			up:        "EXEC('USE tempdb; CREATE TABLE dbo.{table} (id INT)');\nTRUNCATE TABLE dbo.{table};",
			leftovers: []string{"DROP TABLE tempdb.dbo.{table}"}},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.SQLServer), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalBehindUSE copies a table to another database of
// a SQL Server, comes back and empties the table: dbo.<table> is a table of
// each of the two.
func TestMigrateUp_RefusesARemovalBehindUSE(t *testing.T) {
	c := qt.New(t)
	dbURL := dbtarget.URL(c, dbtarget.SQLServer)
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var database string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT DB_NAME()").Scan(&database), qt.IsNil)

	refuseThenAllow(c, dbURL, removal{
		setup: filled, held: countRows, before: 2, finding: "4 destructive/truncate-table",
		up: "USE tempdb;\nSELECT * INTO dbo.{table} FROM [" + database + "].dbo.{table};\nUSE [" + database + "];\n" +
			"TRUNCATE TABLE dbo.{table};",
		leftovers: []string{"DROP TABLE tempdb.dbo.{table}"},
	})
}

// TestMigrateUp_RefusesARemovalOnOracle covers the column forms that name no
// COLUMN, and the text an anonymous block runs.
func TestMigrateUp_RefusesARemovalOnOracle(t *testing.T) {
	const held = "SELECT count(*) FROM user_tab_columns WHERE table_name = upper('{table}') AND column_name IN ('A', 'B')"
	setup := []string{"CREATE TABLE {table} (id NUMBER, a NUMBER, b NUMBER)"}
	for _, row := range []removal{
		{name: "a list of columns", setup: setup, held: held, before: 2, finding: "1 destructive/drop-column", up: "ALTER TABLE {table} DROP (a, b);"},
		{name: "columns set unused", setup: setup, held: held, before: 2, finding: "1 destructive/drop-column", up: "ALTER TABLE {table} SET UNUSED (a, b);"},
		{name: "a text an anonymous block runs", setup: setup, held: held, before: 2, finding: "2 destructive/drop-table",
			up: "BEGIN\nEXECUTE IMMEDIATE 'DROP TABLE {table}';\nEND;\n/"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, dbtarget.URL(c, dbtarget.Oracle), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalOnSQLite covers a statement after a bracketed
// name that holds an apostrophe, after a form feed, and after a trigger on a
// column named begin.
func TestMigrateUp_RefusesARemovalOnSQLite(t *testing.T) {
	const tables = "SELECT count(*) FROM sqlite_schema WHERE type = 'table' AND name = '{table}'"
	for _, row := range []removal{
		{name: "after a name with an apostrophe", setup: filled, held: tables, before: 1, finding: "2 destructive/drop-table",
			up: "CREATE TABLE notes ([author's note] TEXT);\nDROP TABLE {table};"},
		{name: "after a form feed", setup: filled, held: tables, before: 1, finding: "1 destructive/drop-table", up: "DROP\fTABLE {table};"},
		{name: "after a trigger on a column named begin", held: tables, before: 1, finding: "2 destructive/drop-table",
			setup: append([]string{"CREATE TABLE spans ([begin] INT)"}, filled...),
			up:    "CREATE TRIGGER spans_moved AFTER UPDATE OF begin ON spans BEGIN SELECT 1; END;\nDROP TABLE {table};"},
	} {
		t.Run(row.name, func(t *testing.T) {
			c := qt.New(t)
			refuseThenAllow(c, atlasurl.SQLiteURLFromPath(filepath.Join(c.TempDir(), "app.db")), row)
		})
	}
}

// TestMigrateUp_RefusesARemovalBehindTheNameOfTheServer runs a text through a
// procedure name of four parts. The server knows itself by its own name, so the
// text empties the table of the session's database.
func TestMigrateUp_RefusesARemovalBehindTheNameOfTheServer(t *testing.T) {
	c := qt.New(t)
	dbURL := dbtarget.URL(c, dbtarget.SQLServer)
	conn, err := dbschema.ConnectToDatabase(c.Context(), dbURL)
	c.Assert(err, qt.IsNil)
	c.Cleanup(func() { dbschema.CloseAndWarn(conn) })
	var place string
	c.Assert(conn.QueryRowContext(c.Context(), "SELECT QUOTENAME(@@SERVERNAME) + '.' + QUOTENAME(DB_NAME())").Scan(&place), qt.IsNil)

	refuseThenAllow(c, dbURL, removal{
		setup: filled, held: countRows, before: 2, finding: "1 destructive/truncate-table",
		up: "EXEC " + place + ".sys.sp_executesql N'TRUNCATE TABLE dbo.{table}';",
	})
}
