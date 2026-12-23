//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/internal/clirun"
	"ptah.run/internal/dbtarget"
)

// allowJSONType is the URL parameter that lets a session on ClickHouse 24.10
// create a JSON column. The server refuses one without it, with code 44.
const allowJSONType = "?allow_experimental_json_type=1"

// ownTypeTypesQuery reads the columns of the table ev as the server stores them.
const ownTypeTypesQuery = "SELECT concat(name, ' ', type) FROM system.columns WHERE database = currentDatabase() AND table = 'ev'"

// clickHouseOwnTypeSources are tables with a column of ClickHouse's own JSON
// type, written with the arguments in another order than the server stores, and
// on the line that has them, of its Time, Time64 and 512-bit types.
var clickHouseOwnTypeSources = []struct {
	name   string
	engine dbtarget.Engine
	query  string
	create string
	want   []string
}{
	{
		name: "26.12", engine: dbtarget.ClickHouse,
		create: "CREATE TABLE ev (id UInt64, body JSON, tag JSON(SKIP b, a.c INT, max_dynamic_paths = 8), " +
			"maybe Nullable(JSON), many Array(JSON), at Time, fine Time64(6), wide Decimal(120, 2)) ENGINE = MergeTree ORDER BY id",
		want: []string{
			"at Time", "body JSON", "fine Time64(6)", "id UInt64", "many Array(JSON)", "maybe Nullable(JSON)",
			"tag JSON(max_dynamic_paths=8, `a.c` Int32, SKIP b)", "wide Decimal(120, 2)",
		},
	},
	{
		name: "24.10", engine: dbtarget.ClickHouse2410, query: allowJSONType,
		create: "CREATE TABLE ev (id UInt64, body JSON, tag JSON(SKIP b, a.c INT, max_dynamic_paths = 8)) ENGINE = MergeTree ORDER BY id",
		want:   []string{"body JSON", "id UInt64", "tag JSON(max_dynamic_paths=8, `a.c` Int32, SKIP b)"},
	},
}

// exportedClickHouseSchema writes the schema of the database at source in
// format, and returns the arguments that make it a command's desired state.
func exportedClickHouseSchema(c *qt.C, source, format string) []string {
	c.Helper()
	file := filepath.Join(c.TempDir(), "schema."+format)
	exported := runPtahIn(c, "schema", "inspect", "--db-url", source, "--format", format)
	c.Assert(exported.ExitCode, qt.Equals, 0, historyComment(exported))
	c.Assert(os.WriteFile(file, []byte(exported.Stdout), 0o600), qt.IsNil)
	return []string{"--schema-file", file}
}

// exportedClickHouseEntities writes the schema of the database at source as Go
// entities, and returns the arguments that make them a command's desired state.
func exportedClickHouseEntities(c *qt.C, source, _ string) []string {
	c.Helper()
	dir := c.TempDir()
	exported := runPtahIn(c, "introspect", "--db-url", source, "--out", filepath.Join(dir, "entities.go"), "--package", "entities")
	c.Assert(exported.ExitCode, qt.Equals, 0, historyComment(exported))
	return []string{"--root-dir", dir}
}

// TestAnExportKeepsClickHouseOwnTypesE2E exports a table whose columns have
// ClickHouse's own JSON and Time types. The export shows no drift from the
// database it was read from, and it creates the same types there once the
// table is gone. Read as the portable JSON, each export maps the column to
// String, and a plan from it rewrites the column's rows as text.
func TestAnExportKeepsClickHouseOwnTypesE2E(t *testing.T) {
	formats := []struct {
		format string
		export func(c *qt.C, source, format string) []string
	}{
		{"sql", exportedClickHouseSchema},
		{"hcl", exportedClickHouseSchema},
		{"go", exportedClickHouseEntities},
	}
	for _, test := range clickHouseOwnTypeSources {
		for _, form := range formats {
			t.Run(test.name+"/"+form.format, func(t *testing.T) {
				c := qt.New(t)
				database := createdDevDialectDatabase(c, dbtarget.URL(c, test.engine), limitedDropDatabase, renameInPath) + test.query
				conn := connectDevDialect(c, database)
				_, err := conn.ExecContext(c.Context(), test.create)
				c.Assert(err, qt.IsNil)
				desired := form.export(c, database, form.format)
				apply := append([]string{"schema", "apply", "--auto-approve", "--db-url", database}, desired...)

				drift := runPtahIn(c, append([]string{"schema", "drift", "--db-url", database}, desired...)...)
				exported := catalogReadBack(c, database, []string{ownTypeTypesQuery})
				_, err = conn.ExecContext(c.Context(), "DROP TABLE ev SYNC")
				c.Assert(err, qt.IsNil)
				applied := runPtahIn(c, apply...)
				again := runPtahIn(c, apply...)

				c.Assert(drift.ExitCode, qt.Equals, 0, historyComment(drift))
				c.Assert(exported, qt.DeepEquals, [][]string{test.want})
				c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
				c.Assert(applied.Stdout, qt.Contains, "`ev` (\n", historyComment(applied))
				c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
				c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
				c.Assert(catalogReadBack(c, database, []string{ownTypeTypesQuery}), qt.DeepEquals, [][]string{test.want})
			})
		}
	}
}

// TestAChangeToTheClickHouseJSONTypeKeepsTheRowsE2E declares JSON over a String
// column that holds a document. The plan changes the column's type in place,
// the server parses the stored text, and the next apply plans nothing. The test
// has no 24.10 row: that line refuses the change with "The change of data type
// String of column `body` to JSON is not supported".
func TestAChangeToTheClickHouseJSONTypeKeepsTheRowsE2E(t *testing.T) {
	c := qt.New(t)
	database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), limitedDropDatabase, renameInPath)
	conn := connectDevDialect(c, database)
	for _, statement := range []string{
		"CREATE TABLE ev (id UInt64, body String) ENGINE = MergeTree ORDER BY id",
		`INSERT INTO ev VALUES (1, '{"a":7}')`,
	} {
		_, err := conn.ExecContext(c.Context(), statement)
		c.Assert(err, qt.IsNil, qt.Commentf("%s", statement))
	}
	file := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(file, []byte("CREATE TABLE ev (id UInt64, body JSON) ENGINE = MergeTree ORDER BY id;\n"), 0o600), qt.IsNil)
	apply := []string{"schema", "apply", "--auto-approve", "--db-url", database, "--schema-file", file}

	applied := runPtahIn(c, apply...)
	again := runPtahIn(c, apply...)

	c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
	c.Assert(applied.Stdout, qt.Contains, "ALTER TABLE `ev` MODIFY COLUMN `body` JSON;")
	c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
	c.Assert(catalogReadBack(c, database, []string{ownTypeTypesQuery, "SELECT toString(body.a) FROM ev"}),
		qt.DeepEquals, [][]string{{"body JSON", "id UInt64"}, {"7"}})
}

// TestAnAnnotatedJSONFieldOnClickHouseE2E holds the two readings of JSON in a
// Go annotation. The portable type is stored as String, which every supported
// release has, and the render says how to name the server's own type; the
// override names it. Each converges.
func TestAnAnnotatedJSONFieldOnClickHouseE2E(t *testing.T) {
	tests := []struct {
		name       string
		attributes string
		want       string
	}{
		{"portable", `type="JSON"`, "body String"},
		{"override", `type="JSON" platform.clickhouse.type="JSON"`, "body JSON"},
		{"override with arguments", `type="JSON" platform.clickhouse.type="JSON(max_dynamic_paths=8)"`, "body JSON(max_dynamic_paths=8)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := createdDevDialectDatabase(c, dbtarget.URL(c, dbtarget.ClickHouse), limitedDropDatabase, renameInPath)
			entities := annotatedEntityDirectory(c, `name="ev" platform.clickhouse.order_by="id"`,
				`name="id" type="BIGINT" primary="true" not_null="true"`, `name="body" not_null="true" `+test.attributes)

			applied, again := appliedTwice(c, database, entities)

			c.Assert(applied.ExitCode, qt.Equals, 0, historyComment(applied))
			c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
			c.Assert(catalogReadBack(c, database, []string{ownTypeTypesQuery}), qt.DeepEquals, [][]string{{test.want, "id Int64"}})
		})
	}
}

// annotatedEntityDirectory writes a Go entity whose table and fields carry the
// attributes given, and returns its directory.
func annotatedEntityDirectory(c *qt.C, table string, fields ...string) string {
	c.Helper()
	source := "package entities\n\n//ptah:schema:table " + table + "\ntype Entity struct {\n"
	for _, field := range fields {
		source += "\t//ptah:schema:field " + field + "\n\t_ string\n"
	}
	dir := c.TempDir()
	c.Assert(os.WriteFile(filepath.Join(dir, "entities.go"), []byte(source+"}\n"), 0o600), qt.IsNil)
	return dir
}

// appliedTwice applies the entities in dir to database twice.
func appliedTwice(c *qt.C, database, dir string) (first, second clirun.Result) {
	c.Helper()
	apply := []string{"schema", "apply", "--auto-approve", "--db-url", database, "--root-dir", dir}
	return runPtahIn(c, apply...), runPtahIn(c, apply...)
}
