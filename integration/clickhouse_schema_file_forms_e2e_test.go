//go:build integration

package integration_test

import (
	"context"
	neturl "net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
)

// The statements of these tests are ones ClickHouse prints or takes in a
// script: an ASSUME constraint, a table that takes the structure of another
// one, and a database with an engine. Each is declared in a schema file,
// applied, and read back from the server.

// formApply writes schema to a file called name, applies it to url with the
// extra arguments and returns what the command printed.
func formApply(c *qt.C, url, name, schema string, extra ...string) string {
	c.Helper()
	file := filepath.Join(c.TempDir(), name)
	c.Assert(os.WriteFile(file, []byte(schema), 0o600), qt.IsNil)
	applied := runPtahIn(c, append([]string{"schema", "apply", "--db-url", url, "--schema-file", file, "--auto-approve"}, extra...)...)
	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	return applied.Stdout + applied.Stderr
}

// formText reads the one string query answers.
func formText(c *qt.C, conn *dbschema.DatabaseConnection, query string, args ...any) string {
	c.Helper()
	var text string
	c.Assert(conn.QueryRowContext(c.Context(), query, args...).Scan(&text), qt.IsNil)
	return text
}

const syncedSchema = "Schema is synced, no changes to be made.\n"

// TestApplyClickHouseAssumeE2E creates two ASSUME constraints beside a CHECK,
// changes one and drops the other with the column it reads, turns one into a
// CHECK and back, and reads the constraints of the table back each time. The
// plan that follows each apply is empty. A schema that declares no ASSUME
// constraint keeps the ones the table has and says so, and `assumptions = []`
// removes them. The server takes a row an ASSUME constraint does not hold for.
func TestApplyClickHouseAssumeE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			url := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			conn := connectDevDialect(c, url)
			const check = "CONSTRAINT k CHECK id < 100"
			const storage = ") ENGINE = MergeTree ORDER BY id;\n"

			for _, step := range []struct {
				name, schema, want string
			}{
				{
					name: "create",
					schema: "CREATE TABLE t (id UInt32, v Int32, s String, " + check +
						", CONSTRAINT a ASSUME v > 0, CONSTRAINT b ASSUME length(s) < 10 OR v IN (1, 2)" + storage,
					want: "CONSTRAINT a ASSUME, CONSTRAINT b ASSUME, CONSTRAINT k CHECK",
				},
				{
					name:   "change one, drop the other with its column",
					schema: "CREATE TABLE t (id UInt32, v Int32, " + check + ", CONSTRAINT a ASSUME v > 1" + storage,
					want:   "CONSTRAINT k CHECK, CONSTRAINT a ASSUME",
				},
				{
					name:   "an ASSUME becomes a CHECK",
					schema: "CREATE TABLE t (id UInt32, v Int32, " + check + ", CONSTRAINT a CHECK v > 1" + storage,
					want:   "CONSTRAINT k CHECK, CONSTRAINT a CHECK",
				},
				{
					name:   "a CHECK becomes an ASSUME",
					schema: "CREATE TABLE t (id UInt32, v Int32, " + check + ", CONSTRAINT a ASSUME v > 1" + storage,
					want:   "CONSTRAINT k CHECK, CONSTRAINT a ASSUME",
				},
			} {
				applied := formApply(c, url, "schema.sql", step.schema)
				c.Assert(applied, qt.Contains, "Schema apply completed successfully.", qt.Commentf("%s", step.name))
				c.Assert(formText(c, conn, checkConstraints), qt.Equals, step.want, qt.Commentf("%s", step.name))
				c.Assert(formApply(c, url, "schema.sql", step.schema), qt.Equals, syncedSchema, qt.Commentf("%s", step.name))
			}

			rebuildExec(c, conn, "INSERT INTO t VALUES (1, -5)")
			undeclared := "CREATE TABLE t (id UInt32, v Int32, " + check + storage
			c.Assert(formApply(c, url, "schema.sql", undeclared), qt.Contains,
				"ASSUME constraint a is kept because the table declares no ASSUME constraints")
			c.Assert(formText(c, conn, checkConstraints), qt.Equals, "CONSTRAINT k CHECK, CONSTRAINT a ASSUME")

			none := `table "t" {
  engine      = MergeTree
  assumptions = []
  column "id" { type = UInt32 }
  column "v" { type = Int32 }
  primary_key { columns = [column.id] }
  check "k" { expr = "id < 100" }
}
`
			formApply(c, url, "schema.hcl", none)
			c.Assert(formText(c, conn, checkConstraints), qt.Equals, "CONSTRAINT k CHECK")
			c.Assert(formApply(c, url, "schema.hcl", none), qt.Equals, syncedSchema)
		})
	}
}

// copiedTables declares tables that take their structure from another one,
// into an engine of the MergeTree family and out of it, with and without
// clauses of their own.
const copiedTables = `CREATE TABLE b (id UInt32, v Int32 DEFAULT '5' COMMENT 'vc', m Int32 MATERIALIZED v + 1, z String CODEC(ZSTD(3)),
  d Date TTL d + INTERVAL 1 DAY, CONSTRAINT k CHECK v < 100, CONSTRAINT s ASSUME v > 0, INDEX i v TYPE minmax GRANULARITY 2)
  ENGINE = MergeTree PARTITION BY id % 10 PRIMARY KEY id ORDER BY (id, v) TTL d + INTERVAL 9 DAY
  SETTINGS index_granularity = 4096 COMMENT 'bc';
ALTER TABLE b ADD COLUMN extra UInt8;
CREATE TABLE memory ENGINE = Memory AS b COMMENT '';
CREATE TABLE same AS b;
CREATE TABLE commented AS b COMMENT 'mine';
CREATE TABLE resorted AS b ENGINE = ReplacingMergeTree ORDER BY id;
CREATE TABLE inline (x UInt8 PRIMARY KEY, y UInt8) ENGINE = MergeTree;
CREATE TABLE inherited AS inline ENGINE = MergeTree;
CREATE TABLE unsorted AS inline ENGINE = Log;
`

// TestApplyClickHouseTableCopyE2E runs a script of CREATE TABLE ... AS
// statements on the server and applies the same script, as a schema file, to
// an empty database. The comparison of the file with the database the server
// built is empty, and each table Ptah created is, clause for clause, the one
// the server made.
func TestApplyClickHouseTableCopyE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			scripted := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			declared := createdDevDialectDatabase(c, server.url, "DROP DATABASE IF EXISTS %s SYNC", renameInPath)
			fromServer, fromPtah := connectDevDialect(c, scripted), connectDevDialect(c, declared)
			rebuildExec(c, fromServer, strings.Split(strings.TrimSuffix(copiedTables, ";\n"), ";\n")...)

			c.Assert(formApply(c, scripted, "schema.sql", copiedTables), qt.Equals, syncedSchema)
			c.Assert(formApply(c, declared, "schema.sql", copiedTables), qt.Contains, "Schema apply completed successfully.")
			c.Assert(formApply(c, declared, "schema.sql", copiedTables), qt.Equals, syncedSchema)

			// Ptah writes a key in parentheses and a script may not, and the
			// server keeps what was written, so the parentheses are left out.
			const tables = "SELECT arrayStringConcat(arraySort(groupArray(concat(name, ' ', replaceRegexpAll(engine_full, 'tuple|[()]', ''), ' ', comment))), '\\n') " +
				"FROM system.tables " +
				"WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'"
			const columns = "SELECT arrayStringConcat(arraySort(groupArray(concat(table, '.', name, ' ', toString(position), ' ', type, ' ', default_kind, ' ', " +
				"default_expression, ' ', comment, ' ', compression_codec))), '\\n') FROM system.columns " +
				"WHERE database = currentDatabase() AND table != 'ptah_schema_apply_log'"
			const constraints = "SELECT arrayStringConcat(arraySort(groupArray(concat(name, ' ', " +
				"arrayStringConcat(arraySort(extractAll(create_table_query, '(?:CONSTRAINT|INDEX) [^ ]+ [A-Za-z]+|TTL [^,)]+')), ';')))), '\\n') " +
				"FROM system.tables WHERE database = currentDatabase() AND name != 'ptah_schema_apply_log'"
			for _, query := range []string{tables, columns, constraints} {
				c.Assert(formText(c, fromPtah, query), qt.Equals, formText(c, fromServer, query))
			}
		})
	}
}

// TestApplyClickHouseDatabaseEngineE2E declares two databases on a connection
// to the whole server, one with an engine and a comment, and reads both back
// from system.databases. The next plan is empty although the server holds more
// than one of them. A schema that declares another engine and another comment
// for a database that exists is reported and plans nothing, over a connection to
// the server and over one to the database alone.
func TestApplyClickHouseDatabaseEngineE2E(t *testing.T) {
	c := qt.New(t)
	for _, server := range clickHouseServers(c) {
		t.Run(server.name, func(t *testing.T) {
			c := qt.New(t)
			admin := connectDevDialect(c, server.url)
			name := "pde" + strconv.FormatInt(time.Now().UnixNano(), 36)
			plain, other := name+"_a", name+"_b"
			c.Cleanup(func() {
				for _, database := range []string{plain, other} {
					_, err := admin.ExecContext(context.Background(), "DROP DATABASE IF EXISTS "+database+" SYNC")
					c.Check(err, qt.IsNil)
				}
			})
			address, err := neturl.Parse(server.url)
			c.Assert(err, qt.IsNil)
			address.Path = "/"
			whole := address.String()
			address.Path = "/" + plain
			one := address.String()
			schemas := "--schemas=" + plain + "," + other
			table := "CREATE TABLE " + plain + ".t (id UInt32) ENGINE = MergeTree ORDER BY id;\n"
			declared := "CREATE DATABASE " + plain + " ENGINE = Atomic COMMENT 'it''s';\n" +
				"CREATE DATABASE " + other + "\nENGINE = Memory;\n" + table
			held := func() string {
				return formText(c, admin, "SELECT arrayStringConcat(groupArray(concat(engine_full, ' ', comment)), ', ') FROM "+
					"(SELECT * FROM system.databases WHERE startsWith(name, ?) ORDER BY name)", name)
			}

			c.Assert(formApply(c, whole, "schema.sql", declared, schemas), qt.Contains, "Schema apply completed successfully.")
			c.Assert(held(), qt.Equals, "Atomic it's, Memory ")
			c.Assert(formApply(c, whole, "schema.sql", declared, schemas), qt.Equals, syncedSchema)

			changed := "CREATE DATABASE " + plain + " ENGINE = PostgreSQL('h:5432', 'db', 'u', 'hunter2') COMMENT 'other';\n" + table
			for _, target := range [][]string{{whole, "--schemas=" + plain}, {one}} {
				output := formApply(c, target[0], "schema.sql", changed, target[1:]...)
				c.Assert(output, qt.Equals, syncedSchema+
					"UNMANAGED: database "+plain+": the comment is kept, and the schema declares another; no plan changes the comment of a database\n"+
					"UNMANAGED: database "+plain+": the engine Atomic is kept, and the schema declares PostgreSQL; no plan changes the engine of a database\n")
			}
			c.Assert(held(), qt.Equals, "Atomic it's, Memory ")
		})
	}
}
