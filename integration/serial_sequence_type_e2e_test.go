//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	qt "github.com/frankban/quicktest"
)

// serialSequenceRead reads, for the serial column t.id in any schema, its type, the type and the
// highest value of the sequence it owns, and the last value the sequence gave.
const serialSequenceRead = `SELECT format_type(a.atttypid, -1) || ' over ' || format_type(q.seqtypid, NULL) || ' to ' || q.seqmax ||
	' at ' || COALESCE(pg_sequence_last_value(q.seqrelid)::text, 'none')
FROM pg_attribute a
JOIN pg_class t ON t.oid = a.attrelid AND t.relname = 't'
JOIN pg_depend d ON d.refobjid = t.oid AND d.refobjsubid = a.attnum AND d.deptype = 'a' AND d.classid = 'pg_class'::regclass
JOIN pg_sequence q ON q.seqrelid = d.objid
WHERE a.attname = 'id'`

// serialSequenceDatabase is a scratch PostgreSQL database that ran setup.
func serialSequenceDatabase(c *qt.C, setup string) string {
	c.Helper()
	database := postgresScratchDevURL(c, "ptah_serial_type")
	applyEngineFile(c, database, "postgres", setup)
	return database
}

// serialSequenceSchema writes ddl to a schema file and returns its path.
func serialSequenceSchema(c *qt.C, ddl string) string {
	c.Helper()
	path := filepath.Join(c.TempDir(), "schema.sql")
	c.Assert(os.WriteFile(path, []byte(ddl), 0o600), qt.IsNil)
	return path
}

// TestSerialSequenceTypeE2E_HappyPath generates a migration for a changed serial type, runs it
// both ways over three rows, and reads the sequence back each time. The server leaves the
// sequence as it was when ALTER COLUMN TYPE changes the column, so without a statement of its
// own a BIGSERIAL column stops at 2147483647. The next plan has to find nothing to do.
func TestSerialSequenceTypeE2E_HappyPath(t *testing.T) {
	const seed = "INSERT INTO t (n) VALUES ('a'), ('b'), ('c');"
	tests := []struct {
		name   string
		setup  string
		schema string
		before string
		after  string
	}{
		{
			name:   "SERIAL to BIGSERIAL",
			setup:  "CREATE TABLE t (id serial PRIMARY KEY, n text);" + seed,
			schema: "CREATE TABLE t (id bigserial PRIMARY KEY, n text);",
			before: "integer over integer to 2147483647 at 3",
			after:  "bigint over bigint to 9223372036854775807 at 3",
		},
		{
			name:   "BIGSERIAL to SERIAL",
			setup:  "CREATE TABLE t (id bigserial PRIMARY KEY, n text);" + seed,
			schema: "CREATE TABLE t (id serial PRIMARY KEY, n text);",
			before: "bigint over bigint to 9223372036854775807 at 3",
			after:  "integer over integer to 2147483647 at 3",
		},
		{
			name:   "SMALLSERIAL to SERIAL",
			setup:  "CREATE TABLE t (id smallserial PRIMARY KEY, n text);" + seed,
			schema: "CREATE TABLE t (id serial PRIMARY KEY, n text);",
			before: "smallint over smallint to 32767 at 3",
			after:  "integer over integer to 2147483647 at 3",
		},
		{
			name:   "a sequence its bigint column left behind",
			setup:  "CREATE TABLE t (id serial PRIMARY KEY, n text);" + seed + "ALTER TABLE t ALTER COLUMN id TYPE bigint;",
			schema: "CREATE TABLE t (id bigserial PRIMARY KEY, n text);",
			before: "bigint over integer to 2147483647 at 3",
			after:  "bigint over bigint to 9223372036854775807 at 3",
		},
		{
			name:   "a highest value somebody chose stays",
			setup:  "CREATE TABLE t (id serial PRIMARY KEY, n text);" + seed + "ALTER SEQUENCE t_id_seq MAXVALUE 1000;",
			schema: "CREATE TABLE t (id bigserial PRIMARY KEY, n text);",
			before: "integer over integer to 1000 at 3",
			after:  "bigint over bigint to 1000 at 3",
		},
		{
			name:   "a renamed table and a renamed sequence",
			setup:  "CREATE TABLE old (id serial, n text); ALTER TABLE old RENAME TO t; ALTER SEQUENCE old_id_seq RENAME TO \"Old Seq\";" + seed,
			schema: "CREATE TABLE t (id bigserial, n text);",
			before: "integer over integer to 2147483647 at 3",
			after:  "bigint over bigint to 9223372036854775807 at 3",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := serialSequenceDatabase(c, test.setup)
			schema := serialSequenceSchema(c, test.schema)
			migrations := c.TempDir()
			reads := []string{serialSequenceRead, "SELECT id || n FROM t"}
			rows := []string{"1a", "2b", "3c"}
			c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{test.before}, rows})

			_, diagnostics, err := runPtahSplitStreams(c.Context(), []string{
				"migrations", "generate", "--db-url", database, "--schema-file", schema, "--migrations-dir", migrations,
			})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
			_, diagnostics, err = runPtahSplitStreams(c.Context(), []string{"migrations", "up", "--db-url", database, "--migrations-dir", migrations})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
			c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{test.after}, rows})
			again, diagnostics, err := runPtahSplitStreams(c.Context(), []string{
				"schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve",
			})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
			c.Assert(again, qt.Equals, "Schema is synced, no changes to be made.\n")

			_, diagnostics, err = runPtahSplitStreams(c.Context(), []string{
				"migrations", "down", "--db-url", database, "--migrations-dir", migrations, "--target", "0", "--confirm",
			})
			c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
			c.Assert(catalogReadBack(c, database, reads), qt.DeepEquals, [][]string{{test.before}, rows})
		})
	}
}

// TestSerialSequenceTypeE2E_RowsPastTheOldLimit applies BIGSERIAL to a table of another schema
// whose sequence stands at the last integer, and inserts a row. The sequence gives the next
// number, which the old type does not hold.
func TestSerialSequenceTypeE2E_RowsPastTheOldLimit(t *testing.T) {
	c := qt.New(t)
	database := serialSequenceDatabase(c, "CREATE SCHEMA app; CREATE TABLE app.t (id serial PRIMARY KEY, n text);"+
		"SELECT setval('app.t_id_seq', 2147483646); INSERT INTO app.t (n) VALUES ('a');")
	schema := serialSequenceSchema(c, "CREATE SCHEMA app; CREATE TABLE app.t (id bigserial PRIMARY KEY, n text);")

	_, diagnostics, err := runPtahSplitStreams(c.Context(), []string{
		"schema", "apply", "--db-url", database, "--schema-file", schema, "--schemas", "app", "--auto-approve",
	})

	c.Assert(err, qt.IsNil, qt.Commentf("%s", diagnostics))
	applyEngineFile(c, database, "postgres", "INSERT INTO app.t (n) VALUES ('b');")
	c.Assert(catalogReadBack(c, database, []string{"SELECT id || n FROM app.t"}), qt.DeepEquals, [][]string{{"2147483647a", "2147483648b"}})
}

// TestSerialSequenceTypeE2E_FailurePath declares a narrower type than the sequence can take. The
// server refuses the sequence's change, which goes ahead of the column's, and the table and its
// sequence stay as they were.
func TestSerialSequenceTypeE2E_FailurePath(t *testing.T) {
	tests := []struct {
		name    string
		setup   string
		schema  string
		held    string
		wantErr string
	}{
		{
			name:    "a sequence past the limit",
			setup:   "CREATE TABLE t (id bigserial PRIMARY KEY, n text); INSERT INTO t (n) VALUES ('a'); SELECT setval('t_id_seq', 3000000000);",
			schema:  "CREATE TABLE t (id serial PRIMARY KEY, n text);",
			held:    "bigint over bigint to 9223372036854775807 at 3000000000",
			wantErr: "RESTART value (3000000000) cannot be greater than MAXVALUE (2147483647)",
		},
		{
			name: "a highest value the type does not hold",
			setup: "CREATE TABLE t (id serial PRIMARY KEY, n text); INSERT INTO t (n) VALUES ('a');" +
				"ALTER SEQUENCE t_id_seq MAXVALUE 40000;",
			schema:  "CREATE TABLE t (id smallserial PRIMARY KEY, n text);",
			held:    "integer over integer to 40000 at 1",
			wantErr: "MAXVALUE (40000) is out of range for sequence data type smallint",
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			database := serialSequenceDatabase(c, test.setup)
			schema := serialSequenceSchema(c, test.schema)

			_, _, err := runPtahSplitStreams(c.Context(), []string{
				"schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve",
			})

			c.Assert(err, qt.IsNotNil)
			c.Assert(strings.Contains(err.Error(), test.wantErr), qt.IsTrue, qt.Commentf("%s", err))
			c.Assert(catalogReadBack(c, database, []string{serialSequenceRead}), qt.DeepEquals, [][]string{{test.held}})
		})
	}
}
