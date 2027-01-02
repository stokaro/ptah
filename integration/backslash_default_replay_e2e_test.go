//go:build integration

package integration_test

import (
	"os"
	"path/filepath"
	"testing"

	qt "github.com/frankban/quicktest"

	"ptah.run/dbschema"
	"ptah.run/internal/dbtarget"
)

// backslashDefaultSchema holds string defaults whose stored values carry a
// backslash, and one a quote too: a\b and a'b\c under MySQL's default sql_mode.
const backslashDefaultSchema = "CREATE TABLE notes (\n" +
	"  id int PRIMARY KEY,\n" +
	"  a varchar(30) DEFAULT 'a\\\\b',\n" +
	"  q varchar(30) DEFAULT 'a\\'b\\\\c'\n" +
	");\n"

// enumValueSchema holds an enum whose values carry a backslash and a quote:
// e\f and g'h under MySQL's default sql_mode.
const enumValueSchema = "CREATE TABLE notes (\n" +
	"  id int PRIMARY KEY,\n" +
	"  e enum('e\\\\f','g''h') DEFAULT 'g''h'\n" +
	");\n"

// TestIntrospectWritesAnEnumValueAsTheServerStoresItE2E creates the enum,
// runs `ptah introspect`, and reads the enum declaration it writes. The
// catalog writes each value inside the column type as a string literal, with
// the backslash doubled and the quote doubled, so a read that only trims the
// quotes off each piece declares both values with a character too many.
func TestIntrospectWritesAnEnumValueAsTheServerStoresItE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			c := qt.New(t)
			scratch := newMySQLFamilyScratch(c, test.engine)
			name, _ := scratch.database(c, "enum_values")
			database := replaceMySQLDatabaseName(c, scratch.adminURL, name)
			schema := filepath.Join(c.TempDir(), "schema.sql")
			c.Assert(os.WriteFile(schema, []byte(enumValueSchema), 0o600), qt.IsNil)
			created := runPtahIn(c, "schema", "apply", "--db-url", database, "--schema-file", schema, "--auto-approve")
			out := filepath.Join(c.TempDir(), "models")

			introspected := runPtahIn(c, "introspect", "--db-url", database, "--output", out, "--single-file")

			c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
			c.Assert(introspected.ExitCode, qt.Equals, 0, historyComment(introspected))
			source, err := os.ReadFile(filepath.Join(out, "schema.go"))
			c.Assert(err, qt.IsNil)
			c.Assert(string(source), qt.Contains, `//ptah:schema:enum name="notes_e" values="e\\f,g'h"`)
		})
	}
}

func TestDBReadReplaysMySQLDefaultsE2E(t *testing.T) {
	tests := []struct {
		name   string
		engine dbtarget.Engine
	}{
		{name: "mysql", engine: dbtarget.MySQLAdmin},
		{name: "mariadb", engine: dbtarget.MariaDBAdmin},
	}
	for _, row := range []struct{ name, schema, insert, query, want string }{
		{"literal_default_replay", literalDefaultSchema, "INSERT INTO literals (id) VALUES (1)", "SELECT CONCAT_WS(',', b + 0, HEX(x), HEX(h), n, o + 0, HEX(p), w, u, j, d, t, s, HEX(q), m, v, l, HEX(f), HEX(k)) FROM literals", "5,6A6B,61626364,31,6,7879,ABC,u,ab,d'q,A,b,5C27,5,ABC,abc,610A620963,276B27"},
		{"default_parentheses", precedenceDefaultSchema, "INSERT INTO tallies (id) VALUES (1)", "SELECT CONCAT_WS(',', p, q, r, s, u, v, w, e > NOW(), t, CHAR_LENGTH(g), l, n <> 'now()') FROM tallies", "7,9,6,8,2,3,-1,1,ab,36,now(),1"},
		{"backslash_default_replay", backslashDefaultSchema, "INSERT INTO notes (id) VALUES (1)", "SELECT CONCAT_WS(',', HEX(a), HEX(q)) FROM notes", "615C62,6127625C63"},
	} {
		for _, test := range tests {
			t.Run(test.name+"/"+row.name, func(t *testing.T) {
				c := qt.New(t)
				scratch := newMySQLFamilyScratch(c, test.engine)
				sourceName, _ := scratch.database(c, "backslash_read")
				source := replaceMySQLDatabaseName(c, scratch.adminURL, sourceName)
				replayName, _ := scratch.database(c, "backslash_replay")
				replay := replaceMySQLDatabaseName(c, scratch.adminURL, replayName)
				schema := filepath.Join(c.TempDir(), "schema.sql")
				c.Assert(os.WriteFile(schema, []byte(row.schema), 0o600), qt.IsNil)
				created := runPtahIn(c, "schema", "apply", "--db-url", source, "--schema-file", schema, "--auto-approve")
				kept := runPtahIn(c, "schema", "apply", "--db-url", source, "--schema-file", schema, "--auto-approve")

				read := runPtahIn(c, "db", "read", "--db-url", source)
				readFile := filepath.Join(c.TempDir(), "read.sql")
				c.Assert(os.WriteFile(readFile, []byte(read.Stdout), 0o600), qt.IsNil)
				apply := []string{"schema", "apply", "--db-url", replay, "--schema-file", readFile, "--auto-approve"}
				replayed := runPtahIn(c, apply...)
				again := runPtahIn(c, apply...)

				c.Assert(created.ExitCode, qt.Equals, 0, historyComment(created))
				c.Assert(kept.ExitCode, qt.Equals, 0, historyComment(kept))
				c.Assert(again.ExitCode, qt.Equals, 0, historyComment(again))
				c.Assert(kept.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(kept))
				c.Assert(read.ExitCode, qt.Equals, 0, historyComment(read))
				c.Assert(replayed.ExitCode, qt.Equals, 0, historyComment(replayed))
				c.Assert(again.Stdout, qt.Equals, "Schema is synced, no changes to be made.\n", historyComment(again))
				conn, err := dbschema.ConnectToDatabase(c.Context(), replay)
				c.Assert(err, qt.IsNil)
				defer dbschema.CloseAndWarn(conn)
				_, err = conn.ExecContext(c.Context(), row.insert)
				c.Assert(err, qt.IsNil)
				var got string
				c.Assert(conn.QueryRowContext(c.Context(), row.query).Scan(&got), qt.IsNil)
				c.Assert(got, qt.Equals, row.want)
			})
		}
	}
}
